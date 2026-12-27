//! Stateless Streamable HTTP MCP server types, protocol constants, and
//! multi-layer default-deny ACL evaluation.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

use crate::artefacts::{CreateSnapshotRequest, ResolveArtefactMountRequest};
use crate::catalogue_classes::canonical_file_classes;
use crate::client::{DepotClient, MirrorSyncParams};
use crate::error::{DepotError, Result};
use crate::external_mounts::{EXTERNAL_MOUNTS_SCHEMA_VERSION, ExternalMountSpec};
use crate::project_access::{
    PROJECT_ACCESS_SCHEMA_VERSION, ProjectAccessCaller, ProjectAccessOperation,
    ProjectAccessPolicy, evaluate_project_access,
};
use crate::scratch::{ResolveScratchRequest, STORAGE_CATALOGUE_SCHEMA_VERSION};
use crate::worktrees::CreateWorktreeParams;

/// Latest supported MCP protocol revision.
pub const MCP_PROTOCOL_VERSION_LATEST: &str = "2025-06-18";

/// All MCP protocol revisions accepted during `initialize`.
pub const MCP_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26"];

/// Header name that stateless MCP servers MUST never issue, store, or require.
pub const MCP_SESSION_ID_HEADER: &str = "mcp-session-id";

/// Canonical tool names exposed by `agent-depot`.
pub const TOOL_LIST_MIRRORS: &str = "depot_list_mirrors";
pub const TOOL_SYNC_MIRROR: &str = "depot_sync_mirror";
pub const TOOL_CREATE_WORKTREE: &str = "depot_create_worktree";
pub const TOOL_FINISH_WORKTREE: &str = "depot_finish_worktree";
pub const TOOL_LIST_WORKTREES: &str = "depot_list_worktrees";
pub const TOOL_SWEEP_WORKTREES: &str = "depot_sweep_worktrees";
pub const TOOL_CACHE_STATS: &str = "depot_cache_stats";
pub const TOOL_CACHE_EVICT: &str = "depot_cache_evict";
pub const TOOL_LIST_ICONS: &str = "depot_list_icons";
pub const TOOL_TRIGGER_BACKUP: &str = "depot_trigger_backup";
pub const TOOL_LIST_BACKUPS: &str = "depot_list_backups";
pub const TOOL_GENERATE_BUNDLE: &str = "depot_generate_bundle";
pub const TOOL_GET_BUNDLE_MANIFEST: &str = "depot_get_bundle_manifest";
pub const TOOL_ARTEFACT_LIST: &str = "artefact_list";
pub const TOOL_ARTEFACT_SNAPSHOT_CREATE: &str = "artefact_snapshot_create";
pub const TOOL_ARTEFACT_SNAPSHOT_RESTORE: &str = "artefact_snapshot_restore";
pub const TOOL_ARTEFACT_MOUNT_RESOLVE: &str = "artefact_mount_resolve";
pub const TOOL_STORAGE_CONTRACT_GET: &str = "storage_contract_get";
pub const TOOL_STORAGE_FILE_CLASSES_LIST: &str = "storage_file_classes_list";
pub const TOOL_SCRATCH_CONTRACT_RESOLVE: &str = "scratch_contract_resolve";
pub const TOOL_PROJECT_BUCKET_ACCESS_CHECK: &str = "project_bucket_access_check";
pub const TOOL_EXTERNAL_MOUNTS_LIST: &str = "external_mounts_list";
pub const TOOL_EXTERNAL_MOUNT_REGISTER: &str = "external_mount_register";
pub const TOOL_EXTERNAL_MOUNT_PLAN: &str = "external_mount_plan";
pub const TOOL_EXTERNAL_MOUNT_LS: &str = "external_mount_ls";
pub const TOOL_EXTERNAL_MOUNT_STAT: &str = "external_mount_stat";

/// ACL scope granted for read-only artefact operations.
pub const SCOPE_ARTEFACTS_READ: &str = "artefacts:read";
/// ACL scope granted for write/snapshot/restore artefact operations.
pub const SCOPE_ARTEFACTS_WRITE: &str = "artefacts:write";
/// ACL scope granted for read-only storage and scratch contract inspection.
pub const SCOPE_CONTRACTS_READ: &str = "contracts:read";

/// All supported MCP tool names.
pub const ALL_MCP_TOOLS: &[&str] = &[
    TOOL_LIST_MIRRORS,
    TOOL_SYNC_MIRROR,
    TOOL_CREATE_WORKTREE,
    TOOL_FINISH_WORKTREE,
    TOOL_LIST_WORKTREES,
    TOOL_SWEEP_WORKTREES,
    TOOL_CACHE_STATS,
    TOOL_CACHE_EVICT,
    TOOL_LIST_ICONS,
    TOOL_TRIGGER_BACKUP,
    TOOL_LIST_BACKUPS,
    TOOL_GENERATE_BUNDLE,
    TOOL_GET_BUNDLE_MANIFEST,
    TOOL_ARTEFACT_LIST,
    TOOL_ARTEFACT_SNAPSHOT_CREATE,
    TOOL_ARTEFACT_SNAPSHOT_RESTORE,
    TOOL_ARTEFACT_MOUNT_RESOLVE,
    TOOL_STORAGE_CONTRACT_GET,
    TOOL_STORAGE_FILE_CLASSES_LIST,
    TOOL_SCRATCH_CONTRACT_RESOLVE,
    TOOL_PROJECT_BUCKET_ACCESS_CHECK,
    TOOL_EXTERNAL_MOUNTS_LIST,
    TOOL_EXTERNAL_MOUNT_REGISTER,
    TOOL_EXTERNAL_MOUNT_PLAN,
    TOOL_EXTERNAL_MOUNT_LS,
    TOOL_EXTERNAL_MOUNT_STAT,
];

/// Destructive MCP tools that require explicit `write` or `admin` role.
pub const DESTRUCTIVE_MCP_TOOLS: &[&str] = &[
    TOOL_FINISH_WORKTREE,
    TOOL_SWEEP_WORKTREES,
    TOOL_CACHE_EVICT,
    TOOL_TRIGGER_BACKUP,
    TOOL_ARTEFACT_SNAPSHOT_RESTORE,
];

/// Authorization role assigned to an MCP principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum McpRole {
    /// Read-only access to explicitly permitted tools and scopes.
    #[default]
    ReadOnly,
    /// Read and write access, including explicitly granted destructive operations.
    Write,
    /// Full administrative access within explicitly granted tool and repo allowlists.
    Admin,
}

impl McpRole {
    /// Return whether this role satisfies write/destructive operation requirements.
    pub fn can_write(self) -> bool {
        matches!(self, Self::Write | Self::Admin)
    }
}

/// Bearer token grant mapping a secret token to a principal, role, and allowlists.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpTokenPolicy {
    /// Bearer token secret.
    pub token: String,
    /// Logical principal identifier (used in audit logs).
    pub principal: String,
    /// Role granted to this principal.
    #[serde(default)]
    pub role: McpRole,
    /// Layer 2 allowlist: tool names (or `"*"`) permitted for this principal. Empty denies all.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// Layer 3 allowlist: repo scopes (`"org/repo"`, `"org/*"`, or `"*"`). Empty denies repo-scoped calls.
    #[serde(default)]
    pub allowed_repos: Vec<String>,
    /// Optional verified project identifier bound to this token for `project-access-v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

impl fmt::Debug for McpTokenPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpTokenPolicy")
            .field("token", &"<redacted>")
            .field("principal", &self.principal)
            .field("role", &self.role)
            .field("allowed_tools", &self.allowed_tools)
            .field("allowed_repos", &self.allowed_repos)
            .field("project_id", &self.project_id)
            .finish()
    }
}

/// Default policy applied only when `acl_enabled = false`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct McpUnauthenticatedPolicy {
    pub principal: String,
    pub role: McpRole,
    pub allowed_tools: Vec<String>,
    pub allowed_repos: Vec<String>,
}

impl Default for McpUnauthenticatedPolicy {
    fn default() -> Self {
        Self {
            principal: "anonymous".to_string(),
            role: McpRole::ReadOnly,
            allowed_tools: Vec::new(),
            allowed_repos: Vec::new(),
        }
    }
}

/// MCP server and multi-layer ACL configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct McpConfig {
    /// Enable the stateless Streamable HTTP MCP endpoints (`/mcp`, `/mcp/healthz`, `/mcp/readyz`).
    pub enabled: bool,
    /// Enforce Bearer token authentication and default-deny ACLs on `POST /mcp`.
    ///
    /// When `true` (default), requests without a matching Bearer token are rejected
    /// with `401 Unauthorized`, and an empty `tokens` list denies all requests.
    pub acl_enabled: bool,
    /// Configured Bearer token grants.
    pub tokens: Vec<McpTokenPolicy>,
    /// Policy evaluated when `acl_enabled` is explicitly set to `false`.
    pub unauthenticated_policy: McpUnauthenticatedPolicy,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            acl_enabled: true,
            tokens: Vec::new(),
            unauthenticated_policy: McpUnauthenticatedPolicy::default(),
        }
    }
}

/// Authenticated and resolved principal context for a single stateless MCP request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpPrincipal {
    pub name: String,
    pub role: McpRole,
    pub allowed_tools: Vec<String>,
    pub allowed_repos: Vec<String>,
    /// Verified project identity bound from token configuration (never self-asserted by tool arguments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

impl McpPrincipal {
    /// Return whether this principal has an explicit artefact scope matching `op`.
    fn has_explicit_artefact_scope(&self, op: ProjectAccessOperation) -> bool {
        self.allowed_tools.iter().any(|pattern| {
            pattern == "*"
                || match op {
                    ProjectAccessOperation::Read => {
                        pattern == SCOPE_ARTEFACTS_READ || pattern == SCOPE_ARTEFACTS_WRITE
                    }
                    ProjectAccessOperation::Edit
                    | ProjectAccessOperation::DeleteResource
                    | ProjectAccessOperation::Admin => pattern == SCOPE_ARTEFACTS_WRITE,
                }
        })
    }

    /// Check Layer 2 (tool-level default-deny) authorization for `tool`.
    pub fn can_call_tool(&self, tool: &str) -> bool {
        // Any authenticated principal with a bound project_id may inspect its own
        // project-access-v1 decisions and attempt project-scoped artefact calls
        // (which are further enforced by evaluate_project_access in execute_tool).
        if self.project_id.is_some()
            && matches!(
                tool,
                TOOL_PROJECT_BUCKET_ACCESS_CHECK
                    | TOOL_ARTEFACT_LIST
                    | TOOL_ARTEFACT_MOUNT_RESOLVE
                    | TOOL_ARTEFACT_SNAPSHOT_CREATE
                    | TOOL_ARTEFACT_SNAPSHOT_RESTORE
            )
        {
            return true;
        }
        if self.allowed_tools.is_empty() {
            return false;
        }
        let tool_allowed = self.allowed_tools.iter().any(|pattern| {
            pattern == "*"
                || pattern == tool
                || (pattern == SCOPE_ARTEFACTS_READ
                    && matches!(tool, TOOL_ARTEFACT_LIST | TOOL_ARTEFACT_MOUNT_RESOLVE))
                || (pattern == SCOPE_ARTEFACTS_WRITE
                    && matches!(
                        tool,
                        TOOL_ARTEFACT_LIST
                            | TOOL_ARTEFACT_MOUNT_RESOLVE
                            | TOOL_ARTEFACT_SNAPSHOT_CREATE
                            | TOOL_ARTEFACT_SNAPSHOT_RESTORE
                    ))
                || (pattern == SCOPE_CONTRACTS_READ
                    && matches!(
                        tool,
                        TOOL_STORAGE_CONTRACT_GET
                            | TOOL_STORAGE_FILE_CLASSES_LIST
                            | TOOL_SCRATCH_CONTRACT_RESOLVE
                            | TOOL_PROJECT_BUCKET_ACCESS_CHECK
                            | TOOL_EXTERNAL_MOUNTS_LIST
                            | TOOL_EXTERNAL_MOUNT_PLAN
                            | TOOL_EXTERNAL_MOUNT_LS
                            | TOOL_EXTERNAL_MOUNT_STAT
                    ))
        });
        if !tool_allowed {
            return false;
        }
        if is_destructive_tool(tool) && !self.role.can_write() {
            return false;
        }
        if matches!(
            tool,
            TOOL_SYNC_MIRROR
                | TOOL_CREATE_WORKTREE
                | TOOL_GENERATE_BUNDLE
                | TOOL_ARTEFACT_SNAPSHOT_CREATE
                | TOOL_ARTEFACT_SNAPSHOT_RESTORE
                | TOOL_EXTERNAL_MOUNT_REGISTER
        ) {
            return self.role.can_write();
        }
        true
    }

    /// Check Layer 3 (resource/scope boundary) authorization for `org`/`repo`.
    ///
    /// Supports exact `"org/repo"`, org glob `"org/*"`, and wildcard `"*"`.
    /// An empty `allowed_repos` allowlist ALWAYS denies.
    pub fn allows_repo(&self, org: &str, repo: &str) -> bool {
        if self.allowed_repos.is_empty() {
            return false;
        }
        let target = format!("{org}/{repo}");
        self.allowed_repos.iter().any(|pattern| {
            pattern == "*"
                || pattern == &target
                || pattern
                    .strip_suffix("/*")
                    .is_some_and(|prefix| prefix == org)
        })
    }

    /// Check Layer 3 authorization for an org-level filter.
    pub fn allows_org(&self, org: &str) -> bool {
        if self.allowed_repos.is_empty() {
            return false;
        }
        self.allowed_repos.iter().any(|pattern| {
            pattern == "*"
                || pattern
                    .strip_suffix("/*")
                    .is_some_and(|prefix| prefix == org)
                || pattern
                    .split_once('/')
                    .is_some_and(|(p_org, _)| p_org == org)
        })
    }

    /// Return whether this principal has an unrestricted wildcard repo scope.
    pub fn has_wildcard_repo_scope(&self) -> bool {
        self.allowed_repos.iter().any(|p| p == "*")
    }
}

/// Evaluate Layer 1 (transport/auth) and resolve the [`McpPrincipal`] for an incoming request.
pub fn authenticate_mcp_request(
    config: &McpConfig,
    authorization_header: Option<&str>,
) -> Result<McpPrincipal> {
    if !config.acl_enabled {
        return Ok(McpPrincipal {
            name: config.unauthenticated_policy.principal.clone(),
            role: config.unauthenticated_policy.role,
            allowed_tools: config.unauthenticated_policy.allowed_tools.clone(),
            allowed_repos: config.unauthenticated_policy.allowed_repos.clone(),
            project_id: None,
        });
    }

    if config.tokens.is_empty() {
        return Err(DepotError::Unauthorized(
            "MCP ACLs are enabled but no tokens are configured (default-deny)".to_string(),
        ));
    }

    let raw = authorization_header.ok_or_else(|| {
        DepotError::Unauthorized("missing Authorization Bearer header".to_string())
    })?;

    let token = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            DepotError::Unauthorized("invalid Authorization header; expected Bearer token".into())
        })?;

    let presented = token.as_bytes();
    for entry in &config.tokens {
        if entry.token.is_empty() {
            continue;
        }
        let expected = entry.token.as_bytes();
        if expected.len() == presented.len() && bool::from(expected.ct_eq(presented)) {
            return Ok(McpPrincipal {
                name: entry.principal.clone(),
                role: entry.role,
                allowed_tools: entry.allowed_tools.clone(),
                allowed_repos: entry.allowed_repos.clone(),
                project_id: entry.project_id.clone(),
            });
        }
    }

    Err(DepotError::Unauthorized("invalid MCP bearer token".into()))
}

/// Return whether `tool` is classified as destructive.
pub fn is_destructive_tool(tool: &str) -> bool {
    DESTRUCTIVE_MCP_TOOLS.contains(&tool)
}

/// Negotiate the MCP protocol version for `initialize`.
pub fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &supported in MCP_PROTOCOL_VERSIONS {
            if supported == req {
                return supported;
            }
        }
    }
    MCP_PROTOCOL_VERSION_LATEST
}

/// JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Standard JSON-RPC 2.0 and MCP error codes.
pub mod rpc_code {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;
    pub const FORBIDDEN: i64 = -32003;
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    pub fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Value, code: i64, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

/// Outcome of dispatching a single stateless MCP JSON-RPC request.
#[derive(Debug, Clone)]
pub struct McpDispatchOutcome {
    pub method: String,
    pub tool: Option<String>,
    pub result_label: &'static str,
    pub response: Option<JsonRpcResponse>,
    pub forbidden: bool,
}

/// Build the full catalog of MCP tool descriptors.
pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": TOOL_LIST_MIRRORS,
            "description": "List managed bare git mirrors, optionally filtered by forge or owner/org.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "forge": { "type": "string" },
                    "org": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_SYNC_MIRROR,
            "description": "Create or synchronize a bare git mirror for an org/repo.",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo"],
                "properties": {
                    "forge": { "type": "string" },
                    "org": { "type": "string" },
                    "repo": { "type": "string" },
                    "upstream_url": { "type": "string" },
                    "force": { "type": "boolean" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_CREATE_WORKTREE,
            "description": "Create a task worktree from a mirrored repository.",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo", "task"],
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" },
                    "task": { "type": "string" },
                    "branch": { "type": "string" },
                    "base_ref": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_FINISH_WORKTREE,
            "description": "Remove a managed task worktree (destructive; requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo", "task"],
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" },
                    "task": { "type": "string" },
                    "force": { "type": "boolean" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true }
        }),
        json!({
            "name": TOOL_LIST_WORKTREES,
            "description": "List managed task worktrees, optionally filtered by org or repo.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_SWEEP_WORKTREES,
            "description": "Sweep stale clean task worktrees (destructive when dry_run=false; requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["max_age_secs"],
                "properties": {
                    "max_age_secs": { "type": "integer", "minimum": 0 },
                    "dry_run": { "type": "boolean" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true }
        }),
        json!({
            "name": TOOL_CACHE_STATS,
            "description": "Return combined pull-through cache statistics across Cargo, npm, and OCI.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_CACHE_EVICT,
            "description": "Evict least-recently-used cache entries (destructive; requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "max_bytes": { "type": "integer", "minimum": 0 }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true }
        }),
        json!({
            "name": TOOL_LIST_ICONS,
            "description": "List canonical icons stored in the depot icon hub.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "prefix": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_TRIGGER_BACKUP,
            "description": "Create and upload a repository archive backup (destructive/write; requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo"],
                "properties": {
                    "forge": { "type": "string" },
                    "org": { "type": "string" },
                    "repo": { "type": "string" },
                    "ref": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true }
        }),
        json!({
            "name": TOOL_LIST_BACKUPS,
            "description": "List stored archive backup manifests, optionally filtered by org and repo.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_GENERATE_BUNDLE,
            "description": "Generate a base or incremental Git bundle for a mirrored repository (requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo"],
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" },
                    "force_base": { "type": "boolean" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_GET_BUNDLE_MANIFEST,
            "description": "Retrieve the Git bundle-uri chain manifest for a mirrored repository.",
            "inputSchema": {
                "type": "object",
                "required": ["org", "repo"],
                "properties": {
                    "org": { "type": "string" },
                    "repo": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_ARTEFACT_LIST,
            "description": "List bucket-backed artefact objects within a namespace (requires artefacts:read).",
            "inputSchema": {
                "type": "object",
                "required": ["namespace"],
                "properties": {
                    "namespace": { "type": "string" },
                    "prefix": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_ARTEFACT_SNAPSHOT_CREATE,
            "description": "Create a content-addressed directory snapshot manifest (requires artefacts:write and write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["namespace", "source_dir"],
                "properties": {
                    "namespace": { "type": "string" },
                    "source_dir": { "type": "string" },
                    "snapshot_id": { "type": "string" },
                    "parent_snapshot_id": { "type": "string" },
                    "volume": { "type": "string" },
                    "git_repo": { "type": "string" },
                    "git_ref": { "type": "string" },
                    "git_bundle_uri": { "type": "string" },
                    "labels": { "type": "object", "additionalProperties": { "type": "string" } }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_ARTEFACT_SNAPSHOT_RESTORE,
            "description": "Restore a snapshot manifest into target_dir (destructive; requires artefacts:write and write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["namespace", "snapshot_id", "target_dir"],
                "properties": {
                    "namespace": { "type": "string" },
                    "snapshot_id": { "type": "string" },
                    "target_dir": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true }
        }),
        json!({
            "name": TOOL_ARTEFACT_MOUNT_RESOLVE,
            "description": "Resolve a mounted parent access plan for a stateful artefact namespace (requires artefacts:read).",
            "inputSchema": {
                "type": "object",
                "required": ["namespace"],
                "properties": {
                    "namespace": { "type": "string" },
                    "mount_root": { "type": "string" },
                    "snapshot_id": { "type": "string" },
                    "read_only": { "type": "boolean" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_STORAGE_CONTRACT_GET,
            "description": "Return the canonical storage-catalogue-v1 contract (requires contracts:read).",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_STORAGE_FILE_CLASSES_LIST,
            "description": "Return the canonical 14-class storage file lifecycle registry (requires contracts:read).",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_SCRATCH_CONTRACT_RESOLVE,
            "description": "Resolve and validate an ephemeral /scratch contract (requires contracts:read).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "mount_path": { "type": "string" },
                    "quota_bytes": { "type": "integer", "minimum": 0 },
                    "ttl_seconds": { "type": "integer", "minimum": 0 },
                    "durable_artefacts_dir": { "type": "string" },
                    "durable_workspace_dir": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_PROJECT_BUCKET_ACCESS_CHECK,
            "description": "Evaluate project-access-v1 decision for the authenticated principal against a target namespace.",
            "inputSchema": {
                "type": "object",
                "required": ["namespace"],
                "properties": {
                    "namespace": { "type": "string" },
                    "operation": {
                        "type": "string",
                        "enum": ["read", "edit", "delete_resource", "admin"]
                    }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_EXTERNAL_MOUNTS_LIST,
            "description": "List registered external partition and drive mounts (external-mounts-v1).",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_EXTERNAL_MOUNT_REGISTER,
            "description": "Register or update an external partition or drive mount specification (requires write/admin role).",
            "inputSchema": {
                "type": "object",
                "required": ["mount_id", "display_name", "driver", "node", "source_path", "container_mount_path", "access_mode"],
                "properties": {
                    "mount_id": { "type": "string" },
                    "display_name": { "type": "string" },
                    "driver": { "type": "string", "enum": ["filedeck_embedded", "host_bind", "sshfs_sftp", "network_source"] },
                    "node": { "type": "string" },
                    "source_path": { "type": "string" },
                    "container_mount_path": { "type": "string" },
                    "access_mode": { "type": "string", "enum": ["read_only", "read_write"] },
                    "filedeck_url": { "type": "string" },
                    "owner_project_id": { "type": "string" },
                    "scope": { "type": "string", "enum": ["project_owned", "shared_org", "global_root"] },
                    "require_approval": { "type": "boolean" },
                    "tags": { "type": "array", "items": { "type": "string" } }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_EXTERNAL_MOUNT_PLAN,
            "description": "Resolve a container mount plan and evaluate project-access-v1 for an external mount.",
            "inputSchema": {
                "type": "object",
                "required": ["mount_id"],
                "properties": {
                    "mount_id": { "type": "string" },
                    "operation": {
                        "type": "string",
                        "enum": ["read", "edit", "delete_resource", "admin"]
                    }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_EXTERNAL_MOUNT_LS,
            "description": "List directory entries inside a registered external mount with strict path confinement.",
            "inputSchema": {
                "type": "object",
                "required": ["mount_id"],
                "properties": {
                    "mount_id": { "type": "string" },
                    "path": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
        json!({
            "name": TOOL_EXTERNAL_MOUNT_STAT,
            "description": "Stat a path inside a registered external mount with strict path confinement.",
            "inputSchema": {
                "type": "object",
                "required": ["mount_id"],
                "properties": {
                    "mount_id": { "type": "string" },
                    "path": { "type": "string" }
                },
                "additionalProperties": false
            },
            "annotations": { "readOnlyHint": true, "destructiveHint": false }
        }),
    ]
}

/// Dispatch a stateless MCP JSON-RPC 2.0 request against a [`DepotClient`] under `principal`.
pub async fn dispatch_mcp_request(
    client: &dyn DepotClient,
    principal: &McpPrincipal,
    server_version: &str,
    req: JsonRpcRequest,
) -> McpDispatchOutcome {
    let method = req.method.clone();
    if req.jsonrpc != "2.0" {
        return McpDispatchOutcome {
            method,
            tool: None,
            result_label: "invalid_request",
            response: Some(JsonRpcResponse::err(
                req.id.unwrap_or(Value::Null),
                rpc_code::INVALID_REQUEST,
                "jsonrpc must be '2.0'",
            )),
            forbidden: false,
        };
    }

    match req.method.as_str() {
        "initialize" => {
            let requested = req
                .params
                .as_ref()
                .and_then(|p| p.get("protocolVersion"))
                .and_then(Value::as_str);
            let version = negotiate_protocol_version(requested);
            let id = req.id.unwrap_or(Value::Null);
            let result = json!({
                "protocolVersion": version,
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "agent-depot",
                    "version": server_version,
                }
            });
            McpDispatchOutcome {
                method,
                tool: None,
                result_label: "ok",
                response: Some(JsonRpcResponse::ok(id, result)),
                forbidden: false,
            }
        }
        "notifications/initialized" => McpDispatchOutcome {
            method,
            tool: None,
            result_label: "ok",
            response: None,
            forbidden: false,
        },
        "ping" => McpDispatchOutcome {
            method,
            tool: None,
            result_label: "ok",
            response: Some(JsonRpcResponse::ok(
                req.id.unwrap_or(Value::Null),
                json!({}),
            )),
            forbidden: false,
        },
        "tools/list" => {
            let tools: Vec<Value> = tool_definitions()
                .into_iter()
                .filter(|def| {
                    def.get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|name| principal.can_call_tool(name))
                })
                .collect();
            McpDispatchOutcome {
                method,
                tool: None,
                result_label: "ok",
                response: Some(JsonRpcResponse::ok(
                    req.id.unwrap_or(Value::Null),
                    json!({ "tools": tools }),
                )),
                forbidden: false,
            }
        }
        "tools/call" => {
            let id = req.id.unwrap_or(Value::Null);
            let params = req.params.unwrap_or(Value::Null);
            let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
                return McpDispatchOutcome {
                    method,
                    tool: None,
                    result_label: "invalid_params",
                    response: Some(JsonRpcResponse::err(
                        id,
                        rpc_code::INVALID_PARAMS,
                        "missing required string param 'name'",
                    )),
                    forbidden: false,
                };
            };
            let tool = tool_name.to_string();
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            if !ALL_MCP_TOOLS.contains(&tool_name) {
                return McpDispatchOutcome {
                    method,
                    tool: Some(tool),
                    result_label: "not_found",
                    response: Some(JsonRpcResponse::err(
                        id,
                        rpc_code::METHOD_NOT_FOUND,
                        format!("unknown MCP tool '{tool_name}'"),
                    )),
                    forbidden: false,
                };
            }

            if !principal.can_call_tool(tool_name) {
                return McpDispatchOutcome {
                    method,
                    tool: Some(tool),
                    result_label: "denied",
                    response: Some(JsonRpcResponse::err(
                        id,
                        rpc_code::FORBIDDEN,
                        format!(
                            "principal '{}' is not permitted to invoke tool '{tool_name}'",
                            principal.name
                        ),
                    )),
                    forbidden: true,
                };
            }

            match execute_tool(client, principal, tool_name, args).await {
                Ok(structured) => {
                    let text = serde_json::to_string(&structured).unwrap_or_default();
                    let payload = json!({
                        "content": [{ "type": "text", "text": text }],
                        "structuredContent": structured,
                        "isError": false
                    });
                    McpDispatchOutcome {
                        method,
                        tool: Some(tool),
                        result_label: "ok",
                        response: Some(JsonRpcResponse::ok(id, payload)),
                        forbidden: false,
                    }
                }
                Err(DepotError::Forbidden(msg)) | Err(DepotError::Unauthorized(msg)) => {
                    McpDispatchOutcome {
                        method,
                        tool: Some(tool),
                        result_label: "denied",
                        response: Some(JsonRpcResponse::err(id, rpc_code::FORBIDDEN, msg)),
                        forbidden: true,
                    }
                }
                Err(err) => McpDispatchOutcome {
                    method,
                    tool: Some(tool),
                    result_label: "error",
                    response: Some(JsonRpcResponse::ok(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": err.to_string() }],
                            "isError": true
                        }),
                    )),
                    forbidden: false,
                },
            }
        }
        other => McpDispatchOutcome {
            method,
            tool: None,
            result_label: "not_found",
            response: Some(JsonRpcResponse::err(
                req.id.unwrap_or(Value::Null),
                rpc_code::METHOD_NOT_FOUND,
                format!("unsupported MCP method '{other}'"),
            )),
            forbidden: false,
        },
    }
}

async fn execute_tool(
    client: &dyn DepotClient,
    principal: &McpPrincipal,
    tool: &str,
    args: Value,
) -> Result<Value> {
    match tool {
        TOOL_LIST_MIRRORS => {
            let forge = opt_str(&args, "forge");
            let org = opt_str(&args, "org");
            if let Some(o) = org
                && !principal.allows_org(o)
            {
                return Err(DepotError::Forbidden(format!(
                    "principal '{}' is not permitted to access org '{o}'",
                    principal.name
                )));
            }
            let mirrors = client
                .list_mirrors(forge, org)
                .await?
                .into_iter()
                .filter(|m| {
                    principal.has_wildcard_repo_scope()
                        || principal.allows_repo(&m.org, &m.repo_name)
                })
                .collect::<Vec<_>>();
            Ok(json!({ "mirrors": mirrors }))
        }
        TOOL_SYNC_MIRROR => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            ensure_repo_allowed(principal, &org, &repo)?;
            let params = MirrorSyncParams {
                forge: opt_str(&args, "forge").map(ToOwned::to_owned),
                org,
                repo,
                upstream_url: opt_str(&args, "upstream_url").map(ToOwned::to_owned),
                force: args.get("force").and_then(Value::as_bool).unwrap_or(false),
            };
            let status = client.sync_mirror(&params).await?;
            Ok(serde_json::to_value(status)?)
        }
        TOOL_CREATE_WORKTREE => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            let task = req_str(&args, "task")?;
            ensure_repo_allowed(principal, &org, &repo)?;
            let params = CreateWorktreeParams {
                org,
                repo,
                task,
                branch: opt_str(&args, "branch").unwrap_or_default().to_string(),
                base_ref: opt_str(&args, "base_ref").unwrap_or_default().to_string(),
            };
            let wt = client.create_worktree(&params).await?;
            Ok(serde_json::to_value(wt)?)
        }
        TOOL_FINISH_WORKTREE => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            let task = req_str(&args, "task")?;
            let force = args.get("force").and_then(Value::as_bool).unwrap_or(false);
            ensure_repo_allowed(principal, &org, &repo)?;
            let res = client.finish_worktree(&org, &repo, &task, force).await?;
            Ok(serde_json::to_value(res)?)
        }
        TOOL_LIST_WORKTREES => {
            let org = opt_str(&args, "org");
            let repo = opt_str(&args, "repo");
            if let (Some(o), Some(r)) = (org, repo) {
                ensure_repo_allowed(principal, o, r)?;
            } else if let Some(o) = org
                && !principal.allows_org(o)
            {
                return Err(DepotError::Forbidden(format!(
                    "principal '{}' is not permitted to access org '{o}'",
                    principal.name
                )));
            }
            let worktrees = client
                .list_worktrees(org, repo)
                .await?
                .into_iter()
                .filter(|wt| {
                    principal.has_wildcard_repo_scope() || principal.allows_repo(&wt.org, &wt.repo)
                })
                .collect::<Vec<_>>();
            Ok(json!({ "worktrees": worktrees }))
        }
        TOOL_SWEEP_WORKTREES => {
            let max_age_secs = args
                .get("max_age_secs")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    DepotError::Mcp("missing required integer param 'max_age_secs'".into())
                })?;
            let dry_run = args.get("dry_run").and_then(Value::as_bool).unwrap_or(true);
            let report = client.sweep_worktrees(max_age_secs, dry_run).await?;
            Ok(serde_json::to_value(report)?)
        }
        TOOL_CACHE_STATS => {
            let stats = client.cache_stats().await?;
            Ok(serde_json::to_value(stats)?)
        }
        TOOL_CACHE_EVICT => {
            let max_bytes = args.get("max_bytes").and_then(Value::as_u64);
            let report = client.cache_evict(max_bytes).await?;
            Ok(serde_json::to_value(report)?)
        }
        TOOL_LIST_ICONS => {
            let prefix = opt_str(&args, "prefix");
            let icons = client.list_icons(prefix).await?;
            Ok(json!({ "icons": icons }))
        }
        TOOL_TRIGGER_BACKUP => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            ensure_repo_allowed(principal, &org, &repo)?;
            let forge = opt_str(&args, "forge");
            let git_ref = opt_str(&args, "ref");
            let manifest = client.trigger_backup(forge, &org, &repo, git_ref).await?;
            Ok(serde_json::to_value(manifest)?)
        }
        TOOL_LIST_BACKUPS => {
            let org = opt_str(&args, "org");
            let repo = opt_str(&args, "repo");
            if let (Some(o), Some(r)) = (org, repo) {
                ensure_repo_allowed(principal, o, r)?;
            } else if let Some(o) = org
                && !principal.allows_org(o)
            {
                return Err(DepotError::Forbidden(format!(
                    "principal '{}' is not permitted to access org '{o}'",
                    principal.name
                )));
            }
            let backups = client
                .list_backups(org, repo)
                .await?
                .into_iter()
                .filter(|b| {
                    principal.has_wildcard_repo_scope() || principal.allows_repo(&b.org, &b.repo)
                })
                .collect::<Vec<_>>();
            Ok(json!({ "backups": backups }))
        }
        TOOL_GENERATE_BUNDLE => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            ensure_repo_allowed(principal, &org, &repo)?;
            let force_base = args
                .get("force_base")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let manifest = client.generate_bundle(&org, &repo, force_base).await?;
            Ok(serde_json::to_value(manifest)?)
        }
        TOOL_GET_BUNDLE_MANIFEST => {
            let org = req_str(&args, "org")?;
            let repo = req_str(&args, "repo")?;
            ensure_repo_allowed(principal, &org, &repo)?;
            let manifest = client.get_bundle_manifest(&org, &repo).await?;
            Ok(serde_json::to_value(manifest)?)
        }
        TOOL_ARTEFACT_LIST => {
            let namespace = req_str(&args, "namespace")?;
            check_project_artefact_access(principal, &namespace, ProjectAccessOperation::Read)?;
            let prefix = opt_str(&args, "prefix");
            let objects = client.list_artefacts(&namespace, prefix).await?;
            Ok(json!({ "objects": objects }))
        }
        TOOL_ARTEFACT_SNAPSHOT_CREATE => {
            let namespace = req_str(&args, "namespace")?;
            check_project_artefact_access(principal, &namespace, ProjectAccessOperation::Edit)?;
            let source_dir = PathBuf::from(req_str(&args, "source_dir")?);
            let labels = args
                .get("labels")
                .and_then(Value::as_object)
                .map(|m| {
                    m.iter()
                        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                        .collect::<BTreeMap<_, _>>()
                })
                .unwrap_or_default();
            let req = CreateSnapshotRequest {
                namespace,
                source_dir,
                snapshot_id: opt_str(&args, "snapshot_id").map(ToOwned::to_owned),
                parent_snapshot_id: opt_str(&args, "parent_snapshot_id").map(ToOwned::to_owned),
                volume: opt_str(&args, "volume").map(ToOwned::to_owned),
                git_repo: opt_str(&args, "git_repo").map(ToOwned::to_owned),
                git_ref: opt_str(&args, "git_ref").map(ToOwned::to_owned),
                git_bundle_uri: opt_str(&args, "git_bundle_uri").map(ToOwned::to_owned),
                labels,
            };
            let manifest = client.create_artefact_snapshot(&req).await?;
            Ok(serde_json::to_value(manifest)?)
        }
        TOOL_ARTEFACT_SNAPSHOT_RESTORE => {
            let namespace = req_str(&args, "namespace")?;
            check_project_artefact_access(principal, &namespace, ProjectAccessOperation::Edit)?;
            let snapshot_id = req_str(&args, "snapshot_id")?;
            let target_dir = PathBuf::from(req_str(&args, "target_dir")?);
            let report = client
                .restore_artefact_snapshot(&namespace, &snapshot_id, &target_dir)
                .await?;
            Ok(serde_json::to_value(report)?)
        }
        TOOL_ARTEFACT_MOUNT_RESOLVE => {
            let namespace = req_str(&args, "namespace")?;
            check_project_artefact_access(principal, &namespace, ProjectAccessOperation::Read)?;
            let req = ResolveArtefactMountRequest {
                namespace,
                mount_root: opt_str(&args, "mount_root").map(PathBuf::from),
                snapshot_id: opt_str(&args, "snapshot_id").map(ToOwned::to_owned),
                read_only: args
                    .get("read_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            };
            let plan = client.resolve_artefact_mount(&req).await?;
            Ok(serde_json::to_value(plan)?)
        }
        TOOL_STORAGE_CONTRACT_GET => {
            let contract = client.storage_contract().await?;
            Ok(serde_json::to_value(contract)?)
        }
        TOOL_STORAGE_FILE_CLASSES_LIST => Ok(json!({
            "schema_version": STORAGE_CATALOGUE_SCHEMA_VERSION,
            "file_classes": canonical_file_classes(),
        })),
        TOOL_SCRATCH_CONTRACT_RESOLVE => {
            let req = ResolveScratchRequest {
                session_id: opt_str(&args, "session_id").map(ToOwned::to_owned),
                mount_path: opt_str(&args, "mount_path").map(ToOwned::to_owned),
                quota_bytes: args.get("quota_bytes").and_then(Value::as_u64),
                ttl_seconds: args.get("ttl_seconds").and_then(Value::as_u64),
                durable_artefacts_dir: opt_str(&args, "durable_artefacts_dir")
                    .map(ToOwned::to_owned),
                durable_workspace_dir: opt_str(&args, "durable_workspace_dir")
                    .map(ToOwned::to_owned),
            };
            let contract = client.resolve_scratch_contract(&req).await?;
            Ok(serde_json::to_value(contract)?)
        }
        TOOL_PROJECT_BUCKET_ACCESS_CHECK => {
            let namespace = req_str(&args, "namespace")?;
            let operation = match opt_str(&args, "operation").unwrap_or("read") {
                "read" => ProjectAccessOperation::Read,
                "edit" => ProjectAccessOperation::Edit,
                "delete_resource" => ProjectAccessOperation::DeleteResource,
                "admin" => ProjectAccessOperation::Admin,
                other => {
                    return Err(DepotError::Mcp(format!(
                        "invalid operation '{other}': expected read, edit, delete_resource, or admin"
                    )));
                }
            };
            let caller = ProjectAccessCaller {
                principal_id: principal.name.clone(),
                project_id: principal.project_id.clone(),
                verified: principal.project_id.is_some(),
            };
            let resource = ProjectAccessPolicy::default().resolve_namespace_meta(&namespace)?;
            let decision = evaluate_project_access(&caller, &resource, operation);
            Ok(json!({
                "schema_version": PROJECT_ACCESS_SCHEMA_VERSION,
                "resource": resource,
                "decision": decision,
            }))
        }
        TOOL_EXTERNAL_MOUNTS_LIST => {
            let mounts = client.list_external_mounts().await?;
            Ok(json!({
                "schema_version": EXTERNAL_MOUNTS_SCHEMA_VERSION,
                "mounts": mounts,
            }))
        }
        TOOL_EXTERNAL_MOUNT_REGISTER => {
            let spec: ExternalMountSpec = serde_json::from_value(args)
                .map_err(|err| DepotError::Mcp(format!("invalid external mount spec: {err}")))?;
            let registered = client.register_external_mount(spec).await?;
            Ok(serde_json::to_value(registered)?)
        }
        TOOL_EXTERNAL_MOUNT_PLAN => {
            let mount_id = req_str(&args, "mount_id")?;
            let operation = match opt_str(&args, "operation") {
                None => None,
                Some("read") => Some(ProjectAccessOperation::Read),
                Some("edit") => Some(ProjectAccessOperation::Edit),
                Some("delete_resource") => Some(ProjectAccessOperation::DeleteResource),
                Some("admin") => Some(ProjectAccessOperation::Admin),
                Some(other) => {
                    return Err(DepotError::Mcp(format!(
                        "invalid operation '{other}': expected read, edit, delete_resource, or admin"
                    )));
                }
            };
            let caller = ProjectAccessCaller {
                principal_id: principal.name.clone(),
                project_id: principal.project_id.clone(),
                verified: principal.project_id.is_some(),
            };
            let plan = client
                .plan_external_mount(&mount_id, &caller, operation)
                .await?;
            Ok(serde_json::to_value(plan)?)
        }
        TOOL_EXTERNAL_MOUNT_LS => {
            let mount_id = req_str(&args, "mount_id")?;
            let subpath = opt_str(&args, "path").unwrap_or("");
            client.list_external_mount_dir(&mount_id, subpath).await
        }
        TOOL_EXTERNAL_MOUNT_STAT => {
            let mount_id = req_str(&args, "mount_id")?;
            let subpath = opt_str(&args, "path").unwrap_or("");
            client.stat_external_mount_path(&mount_id, subpath).await
        }
        other => Err(DepotError::Mcp(format!("unknown MCP tool '{other}'"))),
    }
}

fn check_project_artefact_access(
    principal: &McpPrincipal,
    namespace: &str,
    operation: ProjectAccessOperation,
) -> Result<()> {
    let Some(ref pid) = principal.project_id else {
        return Ok(());
    };
    let caller = ProjectAccessCaller {
        principal_id: principal.name.clone(),
        project_id: Some(pid.clone()),
        verified: true,
    };
    let resource = ProjectAccessPolicy::default().resolve_namespace_meta(namespace)?;
    let decision = evaluate_project_access(&caller, &resource, operation);
    if decision.is_auto_granted() {
        return Ok(());
    }
    if principal.role == McpRole::Admin && principal.has_explicit_artefact_scope(operation) {
        return Ok(());
    }
    let reason = match decision {
        crate::project_access::ProjectAccessDecision::RequiresApproval { reason, .. } => {
            format!("requires_approval: {reason}")
        }
        crate::project_access::ProjectAccessDecision::Denied { reason } => {
            format!("denied: {reason}")
        }
        crate::project_access::ProjectAccessDecision::AutoGranted { .. } => unreachable!(),
    };
    Err(DepotError::Unauthorized(format!(
        "principal '{}' (project '{pid}') blocked by project-access-v1 ({reason})",
        principal.name
    )))
}

fn ensure_repo_allowed(principal: &McpPrincipal, org: &str, repo: &str) -> Result<()> {
    if !principal.allows_repo(org, repo) {
        return Err(DepotError::Forbidden(format!(
            "principal '{}' is not permitted to access repository '{org}/{repo}'",
            principal.name
        )));
    }
    Ok(())
}

fn req_str(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| DepotError::Mcp(format!("missing required string param '{key}'")))
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}
