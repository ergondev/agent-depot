//! Project-scoped automatic read+edit bucket grants and cross-project isolation
//! (`project-access-v1`).
//!
//! Defines deterministic, fail-closed access evaluation for project-owned namespaces
//! (`projects/{project_id}` and `projects/{project_id}/...`) and S3 DNS-safe bucket
//! naming (`ergon-project-{slug}`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{DepotError, Result};

/// Schema version string for the `project-access-v1` contract.
pub const PROJECT_ACCESS_SCHEMA_VERSION: &str = "agent-depot.project-access.v1";

/// Maximum length of a validated project identifier.
pub const MAX_PROJECT_ID_LEN: usize = 128;

/// Maximum length of an S3 DNS-safe bucket name.
pub const MAX_BUCKET_NAME_LEN: usize = 63;

/// Prefix applied to all project-scoped S3 bucket names.
pub const PROJECT_BUCKET_PREFIX: &str = "ergon-project-";

/// Kind of protected resource governed by `project-access-v1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectAccessKind {
    Secret,
    Bucket,
}

/// Operation requested against a project-governed resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectAccessOperation {
    Read,
    Edit,
    DeleteResource,
    Admin,
}

/// Ownership scope of a resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectResourceScope {
    ProjectOwned,
    SharedOrg,
    GlobalRoot,
}

/// Risk classification of a resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectResourceSensitivity {
    Standard,
    HighRisk,
}

/// Caller identity evaluated by `project-access-v1`.
///
/// The `project_id` and `verified` fields MUST come from authenticated server
/// configuration or verified token claims, never from untrusted tool arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ProjectAccessCaller {
    pub principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub verified: bool,
}

/// Metadata describing a target resource evaluated by `project-access-v1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ProjectResourceMeta {
    pub kind: ProjectAccessKind,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_project_id: Option<String>,
    pub scope: ProjectResourceScope,
    pub sensitivity: ProjectResourceSensitivity,
    #[serde(default)]
    pub require_approval: bool,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// Deterministic decision produced by [`evaluate_project_access`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ProjectAccessDecision {
    AutoGranted {
        reason: String,
    },
    RequiresApproval {
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner_project_id: Option<String>,
        operation: ProjectAccessOperation,
        sensitivity: ProjectResourceSensitivity,
    },
    Denied {
        reason: String,
    },
}

impl ProjectAccessDecision {
    /// Return whether this decision automatically grants access.
    pub fn is_auto_granted(&self) -> bool {
        matches!(self, Self::AutoGranted { .. })
    }

    /// Return whether this decision requires explicit approval.
    pub fn requires_approval(&self) -> bool {
        matches!(self, Self::RequiresApproval { .. })
    }

    /// Return whether this decision hard-denies access.
    pub fn is_denied(&self) -> bool {
        matches!(self, Self::Denied { .. })
    }
}

/// Explicit policy override for a namespace prefix or exact namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct BucketPolicyOverride {
    /// Exact namespace or namespace prefix (when ending with `/` or matching a segment prefix).
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_project_id: Option<String>,
    pub scope: ProjectResourceScope,
    #[serde(default = "default_sensitivity")]
    pub sensitivity: ProjectResourceSensitivity,
    #[serde(default)]
    pub require_approval: bool,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

fn default_sensitivity() -> ProjectResourceSensitivity {
    ProjectResourceSensitivity::Standard
}

/// Configurable policy mapping artefact namespaces to [`ProjectResourceMeta`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "snake_case")]
pub struct ProjectAccessPolicy {
    /// Explicit namespace overrides evaluated before default `projects/{project_id}` rules.
    pub overrides: Vec<BucketPolicyOverride>,
}

impl ProjectAccessPolicy {
    /// Resolve [`ProjectResourceMeta`] for `namespace`.
    ///
    /// Evaluation order:
    /// 1. Explicit exact match or longest matching prefix in `self.overrides`.
    /// 2. If `namespace` matches `projects/{pid}` or `projects/{pid}/...` (with valid `pid`),
    ///    default to `ProjectOwned`, `Standard`, `require_approval: false`,
    ///    `owner_project_id: Some(pid)`.
    /// 3. Otherwise fail-closed to `SharedOrg`, `Standard`, `owner_project_id: None`.
    pub fn resolve_namespace_meta(&self, namespace: &str) -> Result<ProjectResourceMeta> {
        let trimmed = namespace.trim();
        if trimmed.is_empty() {
            return Err(DepotError::Config(
                "namespace must not be empty".to_string(),
            ));
        }
        if trimmed.starts_with('/') || trimmed.ends_with('/') {
            return Err(DepotError::Config(format!(
                "invalid namespace '{namespace}': must not start or end with '/'"
            )));
        }

        // Longest exact/prefix override wins for deterministic precedence.
        let mut best_override: Option<&BucketPolicyOverride> = None;
        for ov in &self.overrides {
            let pat = ov.namespace.trim().trim_end_matches('/');
            if pat.is_empty() {
                continue;
            }
            let matches = trimmed == pat
                || trimmed
                    .strip_prefix(pat)
                    .is_some_and(|rest| rest.starts_with('/'));
            if matches {
                let replace = match best_override {
                    None => true,
                    Some(prev) => pat.len() > prev.namespace.trim().trim_end_matches('/').len(),
                };
                if replace {
                    best_override = Some(ov);
                }
            }
        }

        if let Some(ov) = best_override {
            return Ok(ProjectResourceMeta {
                kind: ProjectAccessKind::Bucket,
                namespace: trimmed.to_string(),
                owner_project_id: ov.owner_project_id.clone(),
                scope: ov.scope,
                sensitivity: ov.sensitivity,
                require_approval: ov.require_approval,
                labels: ov.labels.clone(),
            });
        }

        if let Some(pid) = extract_project_id_from_namespace(trimmed) {
            return Ok(ProjectResourceMeta {
                kind: ProjectAccessKind::Bucket,
                namespace: trimmed.to_string(),
                owner_project_id: Some(pid.to_string()),
                scope: ProjectResourceScope::ProjectOwned,
                sensitivity: ProjectResourceSensitivity::Standard,
                require_approval: false,
                labels: BTreeMap::new(),
            });
        }

        Ok(ProjectResourceMeta {
            kind: ProjectAccessKind::Bucket,
            namespace: trimmed.to_string(),
            owner_project_id: None,
            scope: ProjectResourceScope::SharedOrg,
            sensitivity: ProjectResourceSensitivity::Standard,
            require_approval: false,
            labels: BTreeMap::new(),
        })
    }
}

/// Validate a project identifier: `1..=128` ASCII characters in `[A-Za-z0-9._-]`,
/// not `.` or `..`, and containing no `/`.
pub fn validate_project_id(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.len() > MAX_PROJECT_ID_LEN {
        return Err(DepotError::Config(format!(
            "invalid project_id '{raw}': length must be between 1 and {MAX_PROJECT_ID_LEN}"
        )));
    }
    if raw == "." || raw == ".." {
        return Err(DepotError::Config(format!(
            "invalid project_id '{raw}': must not be '.' or '..'"
        )));
    }
    if raw.contains('/') {
        return Err(DepotError::Config(format!(
            "invalid project_id '{raw}': must not contain '/'"
        )));
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DepotError::Config(format!(
            "invalid project_id '{raw}': only ASCII [A-Za-z0-9._-] are allowed"
        )));
    }
    Ok(raw.to_string())
}

/// Map a validated project ID to its canonical namespace `projects/{project_id}`.
pub fn project_namespace(project_id: &str) -> Result<String> {
    let pid = validate_project_id(project_id)?;
    Ok(format!("projects/{pid}"))
}

/// Map a validated project ID and relative subpath to `projects/{project_id}/{subpath}`.
pub fn project_subnamespace(project_id: &str, subpath: &str) -> Result<String> {
    let pid = validate_project_id(project_id)?;
    let trimmed = subpath.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.ends_with('/') {
        return Err(DepotError::Config(format!(
            "invalid project subpath '{subpath}': must be non-empty relative path without leading/trailing '/'"
        )));
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(DepotError::Config(format!(
                "invalid project subpath '{subpath}': contains invalid segment '{segment}'"
            )));
        }
        if !segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(DepotError::Config(format!(
                "invalid project subpath '{subpath}': segment '{segment}' contains disallowed characters"
            )));
        }
    }
    Ok(format!("projects/{pid}/{trimmed}"))
}

/// Extract `project_id` from a namespace if and only if it is `projects/{pid}` or
/// starts with `projects/{pid}/` and `pid` passes [`validate_project_id`].
pub fn extract_project_id_from_namespace(namespace: &str) -> Option<&str> {
    let rest = namespace.strip_prefix("projects/")?;
    let pid = match rest.split_once('/') {
        Some((head, _)) => head,
        None => rest,
    };
    if validate_project_id(pid).is_ok() {
        Some(pid)
    } else {
        None
    }
}

/// Compute a lowercase S3 DNS-safe bucket name `ergon-project-{slug}` (max 63 chars).
///
/// Normalizes `.` and `_` to `-`, lowercases ASCII letters, collapses consecutive
/// hyphens, trims leading/trailing hyphens, and appends a deterministic short SHA-256
/// hex suffix when normalization changes the identifier or the result would exceed 63 chars.
pub fn project_bucket_slug(project_id: &str) -> Result<String> {
    let pid = validate_project_id(project_id)?;

    let mut normalized = String::with_capacity(pid.len());
    let mut prev_hyphen = false;
    for ch in pid.chars() {
        let mapped = match ch {
            'A'..='Z' => ch.to_ascii_lowercase(),
            'a'..='z' | '0'..='9' => ch,
            '.' | '_' | '-' => '-',
            _ => '-',
        };
        if mapped == '-' {
            if !prev_hyphen {
                normalized.push('-');
                prev_hyphen = true;
            }
        } else {
            normalized.push(mapped);
            prev_hyphen = false;
        }
    }
    let trimmed = normalized.trim_matches('-');
    let needs_suffix = trimmed != pid;

    let max_body = MAX_BUCKET_NAME_LEN - PROJECT_BUCKET_PREFIX.len();
    if !needs_suffix && trimmed.len() <= max_body {
        return Ok(format!("{PROJECT_BUCKET_PREFIX}{trimmed}"));
    }

    let hash = Sha256::digest(pid.as_bytes());
    let suffix = hex::encode(&hash[..4]); // 8 lowercase hex chars
    // Reserve '-' + 8-char suffix = 9 chars.
    let max_slug = max_body - (1 + suffix.len());
    let mut base = if trimmed.len() > max_slug {
        trimmed[..max_slug].trim_end_matches('-').to_string()
    } else {
        trimmed.to_string()
    };
    if base.is_empty() {
        base = "proj".to_string();
    }
    Ok(format!("{PROJECT_BUCKET_PREFIX}{base}-{suffix}"))
}

/// Pure deterministic evaluator for `project-access-v1`.
///
/// Fails closed when the caller is unverified or lacks a bound `project_id`.
/// Automatically grants `Read` and `Edit` ONLY when the resource is `ProjectOwned`,
/// belongs to the caller's exact `project_id`, is `Standard` sensitivity, and does
/// not set `require_approval`. Everything else returns `RequiresApproval` (or `Denied`
/// for unverified/unscoped callers).
pub fn evaluate_project_access(
    caller: &ProjectAccessCaller,
    resource: &ProjectResourceMeta,
    operation: ProjectAccessOperation,
) -> ProjectAccessDecision {
    if !caller.verified {
        return ProjectAccessDecision::Denied {
            reason: format!(
                "caller '{}' is not verified; failing closed",
                caller.principal_id
            ),
        };
    }

    let Some(caller_pid) = caller.project_id.as_deref() else {
        return ProjectAccessDecision::Denied {
            reason: format!(
                "caller '{}' has no bound project_id; failing closed",
                caller.principal_id
            ),
        };
    };

    if validate_project_id(caller_pid).is_err() {
        return ProjectAccessDecision::Denied {
            reason: format!(
                "caller '{}' has invalid project_id '{caller_pid}'; failing closed",
                caller.principal_id
            ),
        };
    }

    if resource.scope != ProjectResourceScope::ProjectOwned {
        return ProjectAccessDecision::RequiresApproval {
            reason: format!(
                "namespace '{}' has scope {:?}; non-project resources require approval",
                resource.namespace, resource.scope
            ),
            owner_project_id: resource.owner_project_id.clone(),
            operation,
            sensitivity: resource.sensitivity,
        };
    }

    if resource.owner_project_id.as_deref() != Some(caller_pid) {
        return ProjectAccessDecision::RequiresApproval {
            reason: format!(
                "cross-project isolation: caller project '{caller_pid}' cannot access namespace '{}' owned by {:?}",
                resource.namespace, resource.owner_project_id
            ),
            owner_project_id: resource.owner_project_id.clone(),
            operation,
            sensitivity: resource.sensitivity,
        };
    }

    if resource.sensitivity == ProjectResourceSensitivity::HighRisk {
        return ProjectAccessDecision::RequiresApproval {
            reason: format!(
                "namespace '{}' is marked high_risk and requires explicit approval",
                resource.namespace
            ),
            owner_project_id: resource.owner_project_id.clone(),
            operation,
            sensitivity: resource.sensitivity,
        };
    }

    if resource.require_approval {
        return ProjectAccessDecision::RequiresApproval {
            reason: format!(
                "namespace '{}' explicitly sets require_approval=true",
                resource.namespace
            ),
            owner_project_id: resource.owner_project_id.clone(),
            operation,
            sensitivity: resource.sensitivity,
        };
    }

    match operation {
        ProjectAccessOperation::Read | ProjectAccessOperation::Edit => {
            ProjectAccessDecision::AutoGranted {
                reason: format!(
                    "caller project '{caller_pid}' has automatic {:?} grant on owned standard namespace '{}'",
                    operation, resource.namespace
                ),
            }
        }
        ProjectAccessOperation::DeleteResource | ProjectAccessOperation::Admin => {
            ProjectAccessDecision::RequiresApproval {
                reason: format!(
                    "operation {:?} on namespace '{}' requires explicit approval",
                    operation, resource.namespace
                ),
                owner_project_id: resource.owner_project_id.clone(),
                operation,
                sensitivity: resource.sensitivity,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caller(principal: &str, project_id: Option<&str>, verified: bool) -> ProjectAccessCaller {
        ProjectAccessCaller {
            principal_id: principal.to_string(),
            project_id: project_id.map(ToOwned::to_owned),
            verified,
        }
    }

    #[test]
    fn validates_project_ids() {
        assert_eq!(validate_project_id("alpha").unwrap(), "alpha");
        assert_eq!(validate_project_id("my-proj_1.0").unwrap(), "my-proj_1.0");
        assert_eq!(
            validate_project_id(&"a".repeat(MAX_PROJECT_ID_LEN))
                .unwrap()
                .len(),
            MAX_PROJECT_ID_LEN
        );

        assert!(validate_project_id("").is_err());
        assert!(validate_project_id(".").is_err());
        assert!(validate_project_id("..").is_err());
        assert!(validate_project_id("a/b").is_err());
        assert!(validate_project_id("a b").is_err());
        assert!(validate_project_id(&"a".repeat(MAX_PROJECT_ID_LEN + 1)).is_err());
    }

    #[test]
    fn namespace_helpers_round_trip() {
        assert_eq!(project_namespace("alpha").unwrap(), "projects/alpha");
        assert_eq!(
            project_subnamespace("alpha", "builds/linux").unwrap(),
            "projects/alpha/builds/linux"
        );
        assert!(project_subnamespace("alpha", "/abs").is_err());
        assert!(project_subnamespace("alpha", "a/../b").is_err());
        assert!(project_subnamespace("alpha", "trailing/").is_err());

        assert_eq!(
            extract_project_id_from_namespace("projects/alpha"),
            Some("alpha")
        );
        assert_eq!(
            extract_project_id_from_namespace("projects/alpha/builds/x"),
            Some("alpha")
        );
        assert_eq!(extract_project_id_from_namespace("projects/.."), None);
        assert_eq!(extract_project_id_from_namespace("projects/"), None);
        assert_eq!(extract_project_id_from_namespace("shared/alpha"), None);
    }

    #[test]
    fn bucket_slug_is_dns_safe_and_deterministic() {
        assert_eq!(project_bucket_slug("alpha").unwrap(), "ergon-project-alpha");

        let mixed = project_bucket_slug("My_Proj.1").unwrap();
        assert!(mixed.starts_with("ergon-project-my-proj-1-"));
        assert!(mixed.len() <= MAX_BUCKET_NAME_LEN);
        assert!(
            mixed
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        );
        assert_eq!(mixed, project_bucket_slug("My_Proj.1").unwrap());

        let long_id = "x".repeat(120);
        let long_slug = project_bucket_slug(&long_id).unwrap();
        assert!(long_slug.len() <= MAX_BUCKET_NAME_LEN);
        assert!(long_slug.starts_with("ergon-project-"));
    }

    #[test]
    fn policy_resolves_overrides_and_defaults() {
        let policy = ProjectAccessPolicy {
            overrides: vec![
                BucketPolicyOverride {
                    namespace: "projects/alpha/secrets".to_string(),
                    owner_project_id: Some("alpha".to_string()),
                    scope: ProjectResourceScope::ProjectOwned,
                    sensitivity: ProjectResourceSensitivity::HighRisk,
                    require_approval: true,
                    labels: BTreeMap::new(),
                },
                BucketPolicyOverride {
                    namespace: "global".to_string(),
                    owner_project_id: None,
                    scope: ProjectResourceScope::GlobalRoot,
                    sensitivity: ProjectResourceSensitivity::HighRisk,
                    require_approval: true,
                    labels: BTreeMap::new(),
                },
            ],
        };

        let std_alpha = policy
            .resolve_namespace_meta("projects/alpha/builds")
            .unwrap();
        assert_eq!(std_alpha.scope, ProjectResourceScope::ProjectOwned);
        assert_eq!(std_alpha.owner_project_id.as_deref(), Some("alpha"));
        assert_eq!(std_alpha.sensitivity, ProjectResourceSensitivity::Standard);
        assert!(!std_alpha.require_approval);

        let high_alpha = policy
            .resolve_namespace_meta("projects/alpha/secrets/db")
            .unwrap();
        assert_eq!(high_alpha.sensitivity, ProjectResourceSensitivity::HighRisk);
        assert!(high_alpha.require_approval);

        let shared = policy.resolve_namespace_meta("team-shared").unwrap();
        assert_eq!(shared.scope, ProjectResourceScope::SharedOrg);
        assert!(shared.owner_project_id.is_none());

        let global = policy.resolve_namespace_meta("global/root").unwrap();
        assert_eq!(global.scope, ProjectResourceScope::GlobalRoot);
    }

    #[test]
    fn evaluator_enforces_auto_grant_isolation_and_fail_closed() {
        let policy = ProjectAccessPolicy::default();
        let alpha_meta = policy
            .resolve_namespace_meta("projects/alpha/builds")
            .unwrap();
        let beta_meta = policy.resolve_namespace_meta("projects/beta").unwrap();
        let shared_meta = policy.resolve_namespace_meta("shared-org").unwrap();

        let alpha = caller("agent-a", Some("alpha"), true);
        let unverified = caller("agent-a", Some("alpha"), false);
        let unscoped = caller("agent-anon", None, true);

        // Own-project Read & Edit -> AutoGranted
        assert!(
            evaluate_project_access(&alpha, &alpha_meta, ProjectAccessOperation::Read)
                .is_auto_granted()
        );
        assert!(
            evaluate_project_access(&alpha, &alpha_meta, ProjectAccessOperation::Edit)
                .is_auto_granted()
        );

        // Own-project DeleteResource & Admin -> RequiresApproval
        assert!(
            evaluate_project_access(&alpha, &alpha_meta, ProjectAccessOperation::DeleteResource)
                .requires_approval()
        );
        assert!(
            evaluate_project_access(&alpha, &alpha_meta, ProjectAccessOperation::Admin)
                .requires_approval()
        );

        // Cross-project -> RequiresApproval
        assert!(
            evaluate_project_access(&alpha, &beta_meta, ProjectAccessOperation::Read)
                .requires_approval()
        );
        assert!(
            evaluate_project_access(&alpha, &beta_meta, ProjectAccessOperation::Edit)
                .requires_approval()
        );

        // SharedOrg -> RequiresApproval
        assert!(
            evaluate_project_access(&alpha, &shared_meta, ProjectAccessOperation::Read)
                .requires_approval()
        );

        // High risk / require_approval -> RequiresApproval
        let mut high_risk = alpha_meta.clone();
        high_risk.sensitivity = ProjectResourceSensitivity::HighRisk;
        assert!(
            evaluate_project_access(&alpha, &high_risk, ProjectAccessOperation::Read)
                .requires_approval()
        );

        let mut approval_flag = alpha_meta.clone();
        approval_flag.require_approval = true;
        assert!(
            evaluate_project_access(&alpha, &approval_flag, ProjectAccessOperation::Edit)
                .requires_approval()
        );

        // Unverified or missing project_id -> Denied
        assert!(
            evaluate_project_access(&unverified, &alpha_meta, ProjectAccessOperation::Read)
                .is_denied()
        );
        assert!(
            evaluate_project_access(&unscoped, &alpha_meta, ProjectAccessOperation::Read)
                .is_denied()
        );
    }

    #[test]
    fn decision_serializes_with_snake_case_tag() {
        let dec = ProjectAccessDecision::AutoGranted {
            reason: "ok".to_string(),
        };
        let v = serde_json::to_value(&dec).unwrap();
        assert_eq!(v["decision"], "auto_granted");
        assert_eq!(v["reason"], "ok");

        let req = ProjectAccessDecision::RequiresApproval {
            reason: "cross-project".to_string(),
            owner_project_id: Some("beta".to_string()),
            operation: ProjectAccessOperation::Edit,
            sensitivity: ProjectResourceSensitivity::Standard,
        };
        let v = serde_json::to_value(&req).unwrap();
        assert_eq!(v["decision"], "requires_approval");
        assert_eq!(v["operation"], "edit");
        assert_eq!(v["sensitivity"], "standard");
    }
}
