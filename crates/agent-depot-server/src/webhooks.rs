use std::collections::BTreeMap;
use std::sync::Arc;

use agent_depot::{
    Config, Forge, ForgeKind, GitHubAppConfig, GitHubForge, GitLabConfig, GitLabForge,
};
use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use tracing::{debug, warn};

use crate::state::AppState;

/// Registered webhook endpoint binding a [`Forge`] adapter with its verification secret.
#[derive(Clone)]
pub struct WebhookTarget {
    pub forge: Arc<dyn Forge>,
    pub secret: Option<String>,
}

/// Registry of configured GitHub and GitLab webhook handlers and forge adapters.
#[derive(Clone, Default)]
pub struct WebhookRegistry {
    github: Option<WebhookTarget>,
    gitlab: Option<WebhookTarget>,
    github_orgs: Vec<String>,
    gitlab_orgs: Vec<String>,
}

impl WebhookRegistry {
    /// Build a [`WebhookRegistry`] from node configuration, resolving webhook secrets
    /// from the configured environment variable names.
    pub fn from_config(config: &Config) -> Self {
        Self::from_config_with_env(config, |key| std::env::var(key).ok())
    }

    /// Build a [`WebhookRegistry`] using a custom environment lookup function.
    pub fn from_config_with_env<F>(config: &Config, get_env: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut registry = Self::default();

        for forge_cfg in &config.forges {
            let secret = forge_cfg
                .webhook_secret_env
                .as_deref()
                .and_then(&get_env)
                .filter(|s| !s.is_empty());

            match forge_cfg.kind {
                ForgeKind::GitHub if registry.github.is_none() => {
                    let adapter = GitHubForge::new(GitHubAppConfig {
                        name: forge_cfg.name.clone(),
                        api_url: forge_cfg.api_url.clone(),
                        app_id: forge_cfg.app_id,
                        installation_id: forge_cfg.installation_id,
                        private_key_env: forge_cfg.private_key_env.clone(),
                        token_env: forge_cfg.token_env.clone(),
                        webhook_secret_env: forge_cfg.webhook_secret_env.clone(),
                    });
                    registry.github = Some(WebhookTarget {
                        forge: Arc::new(adapter),
                        secret,
                    });
                    registry.github_orgs = forge_cfg.orgs.clone();
                }
                ForgeKind::GitLab if registry.gitlab.is_none() => {
                    let adapter = GitLabForge::new(GitLabConfig {
                        name: forge_cfg.name.clone(),
                        api_url: forge_cfg.api_url.clone(),
                        token_env: forge_cfg.token_env.clone(),
                        webhook_secret_env: forge_cfg.webhook_secret_env.clone(),
                    });
                    registry.gitlab = Some(WebhookTarget {
                        forge: Arc::new(adapter),
                        secret,
                    });
                    registry.gitlab_orgs = forge_cfg.orgs.clone();
                }
                _ => {}
            }
        }

        registry
    }

    /// Override or attach a GitHub webhook target (useful in tests and custom wiring).
    pub fn with_github(mut self, forge: Arc<dyn Forge>, secret: Option<String>) -> Self {
        self.github = Some(WebhookTarget { forge, secret });
        self
    }

    /// Override or attach a GitLab webhook target (useful in tests and custom wiring).
    pub fn with_gitlab(mut self, forge: Arc<dyn Forge>, secret: Option<String>) -> Self {
        self.gitlab = Some(WebhookTarget { forge, secret });
        self
    }

    /// Configure organizations to discover for the registered GitHub forge.
    pub fn with_github_orgs(mut self, orgs: Vec<String>) -> Self {
        self.github_orgs = orgs;
        self
    }

    /// Configure groups to discover for the registered GitLab forge.
    pub fn with_gitlab_orgs(mut self, orgs: Vec<String>) -> Self {
        self.gitlab_orgs = orgs;
        self
    }

    pub fn github(&self) -> Option<&WebhookTarget> {
        self.github.as_ref()
    }

    pub fn gitlab(&self) -> Option<&WebhookTarget> {
        self.gitlab.as_ref()
    }

    /// Look up a registered [`Forge`] adapter by logical forge name.
    pub fn forge_by_name(&self, name: &str) -> Option<Arc<dyn Forge>> {
        if let Some(target) = &self.github
            && target.forge.name() == name
        {
            return Some(target.forge.clone());
        }
        if let Some(target) = &self.gitlab
            && target.forge.name() == name
        {
            return Some(target.forge.clone());
        }
        None
    }

    /// Return all registered `(forge, orgs)` discovery targets.
    pub fn discovery_targets(&self) -> Vec<(Arc<dyn Forge>, Vec<String>)> {
        let mut targets = Vec::new();
        if let Some(target) = &self.github {
            targets.push((target.forge.clone(), self.github_orgs.clone()));
        }
        if let Some(target) = &self.gitlab {
            targets.push((target.forge.clone(), self.gitlab_orgs.clone()));
        }
        targets
    }
}

/// JSON response returned for accepted webhook deliveries.
#[derive(Debug, Serialize)]
pub struct WebhookAck {
    pub status: &'static str,
    pub forge: String,
    pub event: String,
    pub delivery_id: Option<String>,
    pub repo: Option<String>,
    pub enqueued: bool,
}

#[derive(Debug, Serialize)]
struct WebhookErrorBody {
    error: String,
}

/// Handle `POST /webhooks/github`.
pub async fn handle_github_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let target = state.webhooks().github();
    process_webhook(&state, "github", target, &headers, &body)
}

/// Handle `POST /webhooks/gitlab`.
pub async fn handle_gitlab_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let target = state.webhooks().gitlab();
    process_webhook(&state, "gitlab", target, &headers, &body)
}

fn process_webhook(
    state: &AppState,
    provider_label: &str,
    target: Option<&WebhookTarget>,
    headers: &HeaderMap,
    body: &Bytes,
) -> Response {
    let Some(target) = target else {
        state
            .metrics()
            .record_webhook_verification_failure(provider_label, "unconfigured");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(WebhookErrorBody {
                error: format!("{provider_label} webhook handler is not configured"),
            }),
        )
            .into_response();
    };

    let Some(secret) = target.secret.as_deref().filter(|s| !s.is_empty()) else {
        state
            .metrics()
            .record_webhook_verification_failure(target.forge.name(), "missing_secret");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(WebhookErrorBody {
                error: format!(
                    "webhook secret is not configured for forge '{}'",
                    target.forge.name()
                ),
            }),
        )
            .into_response();
    };

    let header_map = extract_headers(headers);

    if let Err(err) = target.forge.verify_webhook(&header_map, body, secret) {
        let reason = classify_verification_failure(&err.to_string());
        state
            .metrics()
            .record_webhook_verification_failure(target.forge.name(), reason);
        warn!(
            forge = target.forge.name(),
            reason,
            error = %err,
            "rejected webhook delivery due to verification failure"
        );
        return (
            StatusCode::UNAUTHORIZED,
            Json(WebhookErrorBody {
                error: "webhook signature verification failed".to_string(),
            }),
        )
            .into_response();
    }

    let event = match target.forge.parse_webhook(&header_map, body) {
        Ok(event) => event,
        Err(err) => {
            warn!(
                forge = target.forge.name(),
                error = %err,
                "failed to parse verified webhook payload"
            );
            return (
                StatusCode::BAD_REQUEST,
                Json(WebhookErrorBody {
                    error: format!("invalid webhook payload: {err}"),
                }),
            )
                .into_response();
        }
    };

    let event_label = event.kind.metric_label();
    state
        .metrics()
        .record_webhook(target.forge.name(), event_label);

    let enqueued = state.reconcile_queue().enqueue_forge_event(&event);
    debug!(
        forge = target.forge.name(),
        event = event_label,
        delivery_id = ?event.delivery_id,
        repo = ?event.repo,
        enqueued,
        "accepted verified webhook"
    );

    (
        StatusCode::ACCEPTED,
        Json(WebhookAck {
            status: "accepted",
            forge: target.forge.name().to_string(),
            event: event_label.to_string(),
            delivery_id: event.delivery_id,
            repo: event.repo.map(|r| r.to_string()),
            enqueued,
        }),
    )
        .into_response()
}

fn extract_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (name, value) in headers {
        if let Ok(val_str) = value.to_str() {
            map.insert(name.as_str().to_ascii_lowercase(), val_str.to_string());
        }
    }
    map
}

fn classify_verification_failure(message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if lower.contains("missing") {
        "missing_signature"
    } else if lower.contains("format") || lower.contains("hex") {
        "malformed_signature"
    } else {
        "invalid_signature"
    }
}
