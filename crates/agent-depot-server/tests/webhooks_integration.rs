use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_depot::{
    Config, GitHubAppConfig, GitHubForge, GitLabConfig, GitLabForge, RepoId, Result,
};
use agent_depot_server::DepotServer;
use agent_depot_server::reconciler::{ReconcileHandler, ReconcileQueue, ReconcileTask};
use agent_depot_server::webhooks::WebhookRegistry;
use reqwest::StatusCode;
use tokio::sync::oneshot;

struct RecordingReconcileHandler {
    tasks: Arc<Mutex<Vec<ReconcileTask>>>,
}

impl ReconcileHandler for RecordingReconcileHandler {
    fn handle<'a>(
        &'a self,
        task: ReconcileTask,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let tasks = self.tasks.clone();
        Box::pin(async move {
            tasks.lock().unwrap().push(task);
            Ok(())
        })
    }
}

fn ephemeral_config() -> Config {
    let mut cfg = Config::default();
    cfg.node.id = "webhook-test-node".to_string();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let base =
        std::env::temp_dir().join(format!("agent-depot-webhooks-int-{}", std::process::id()));
    cfg.storage.data_dir = base.join("data");
    cfg.storage.mirrors_dir = base.join("mirrors");
    cfg.sync.reconcile_interval_seconds = 3600;
    cfg.sync.reconcile_jitter_seconds = 30;
    cfg
}

#[tokio::test]
async fn github_and_gitlab_webhooks_verify_enqueue_and_export_metrics() {
    let github_secret = "gh-super-secret";
    let gitlab_secret = "gl-super-secret";

    let registry = WebhookRegistry::default()
        .with_github(
            Arc::new(GitHubForge::new(GitHubAppConfig::default())),
            Some(github_secret.to_string()),
        )
        .with_gitlab(
            Arc::new(GitLabForge::new(GitLabConfig::default())),
            Some(gitlab_secret.to_string()),
        );

    let recorded_tasks = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(RecordingReconcileHandler {
        tasks: recorded_tasks.clone(),
    });

    let server = DepotServer::bind_with_components(
        ephemeral_config(),
        registry,
        ReconcileQueue::new(),
        handler,
    )
    .await
    .expect("bind server");

    let http_url = format!("http://{}", server.http_addr());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    tokio::task::yield_now().await;
    let client = reqwest::Client::new();

    // 1. GitHub missing signature -> 401
    let ping_body = br#"{"zen":"Keep it logically awesome."}"#;
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "ping")
        .body(ping_body.to_vec())
        .send()
        .await
        .expect("send github missing sig");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 2. GitHub invalid signature -> 401
    let bad_sig = GitHubForge::sign_payload("wrong-secret", ping_body).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "ping")
        .header("X-Hub-Signature-256", bad_sig)
        .body(ping_body.to_vec())
        .send()
        .await
        .expect("send github invalid sig");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 3. GitHub valid ping -> 202 (not enqueued)
    let ping_sig = GitHubForge::sign_payload(github_secret, ping_body).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "ping")
        .header("X-GitHub-Delivery", "gh-ping-1")
        .header("X-Hub-Signature-256", ping_sig)
        .body(ping_body.to_vec())
        .send()
        .await
        .expect("send github ping");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let ack: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(ack["event"], "ping");
    assert_eq!(ack["enqueued"], false);

    // 4. GitHub valid push -> 202 and reconciled
    let push_body = br#"{
        "ref": "refs/heads/main",
        "after": "0123456789abcdef0123456789abcdef01234567",
        "repository": {"full_name": "ergondev/agent-depot"}
    }"#;
    let push_sig = GitHubForge::sign_payload(github_secret, push_body).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "push")
        .header("X-GitHub-Delivery", "gh-push-1")
        .header("X-Hub-Signature-256", push_sig)
        .body(push_body.to_vec())
        .send()
        .await
        .expect("send github push");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let ack: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(ack["event"], "push");
    assert_eq!(ack["repo"], "github/ergondev/agent-depot");
    assert_eq!(ack["enqueued"], true);

    // 5. GitHub repository created event -> 202 and reconciled
    let created_body = br#"{
        "action": "created",
        "repository": {"full_name": "ergondev/new-mirror"}
    }"#;
    let created_sig = GitHubForge::sign_payload(github_secret, created_body).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "repository")
        .header("X-GitHub-Delivery", "gh-repo-1")
        .header("X-Hub-Signature-256", created_sig)
        .body(created_body.to_vec())
        .send()
        .await
        .expect("send github repo created");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    // 6. GitLab missing & invalid token -> 401
    let gl_push_body = br#"{
        "object_kind": "push",
        "ref": "refs/heads/main",
        "after": "fedcba9876543210fedcba9876543210fedcba98",
        "project": {"path_with_namespace": "ergondev/agent-depot"}
    }"#;
    let resp = client
        .post(format!("{http_url}/webhooks/gitlab"))
        .header("X-Gitlab-Event", "Push Hook")
        .body(gl_push_body.to_vec())
        .send()
        .await
        .expect("send gitlab missing token");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let resp = client
        .post(format!("{http_url}/webhooks/gitlab"))
        .header("X-Gitlab-Event", "Push Hook")
        .header("X-Gitlab-Token", "bad-token")
        .body(gl_push_body.to_vec())
        .send()
        .await
        .expect("send gitlab bad token");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 7. GitLab valid push -> 202 and reconciled
    let resp = client
        .post(format!("{http_url}/webhooks/gitlab"))
        .header("X-Gitlab-Event", "Push Hook")
        .header("X-Gitlab-Event-UUID", "gl-push-1")
        .header("X-Gitlab-Token", gitlab_secret)
        .body(gl_push_body.to_vec())
        .send()
        .await
        .expect("send gitlab push");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let ack: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(ack["event"], "push");
    assert_eq!(ack["repo"], "gitlab/ergondev/agent-depot");
    assert_eq!(ack["enqueued"], true);

    // Wait for all 3 enqueued webhook repo tasks to be processed by the reconciler.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if recorded_tasks.lock().unwrap().len() >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reconciler processed all webhook tasks");

    let tasks = recorded_tasks.lock().unwrap().clone();
    let repos: Vec<RepoId> = tasks
        .into_iter()
        .filter_map(|t| match t {
            ReconcileTask::Repo { repo, .. } => Some(repo),
            ReconcileTask::PeriodicSweep => None,
        })
        .collect();
    assert!(repos.contains(&RepoId::new("github", "ergondev", "agent-depot").unwrap()));
    assert!(repos.contains(&RepoId::new("github", "ergondev", "new-mirror").unwrap()));
    assert!(repos.contains(&RepoId::new("gitlab", "ergondev", "agent-depot").unwrap()));

    // Check Prometheus metrics output.
    let metrics_text = client
        .get(format!("{http_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("agent_depot_webhooks_total{event=\"ping\",forge=\"github\"} 1"));
    assert!(metrics_text.contains("agent_depot_webhooks_total{event=\"push\",forge=\"github\"} 1"));
    assert!(
        metrics_text.contains(
            "agent_depot_webhooks_total{event=\"repository_created\",forge=\"github\"} 1"
        )
    );
    assert!(metrics_text.contains("agent_depot_webhooks_total{event=\"push\",forge=\"gitlab\"} 1"));
    assert!(metrics_text.contains(
        "agent_depot_webhook_verification_failures_total{forge=\"github\",reason=\"missing_signature\"} 1"
    ));
    assert!(metrics_text.contains(
        "agent_depot_webhook_verification_failures_total{forge=\"github\",reason=\"invalid_signature\"} 1"
    ));
    assert!(metrics_text.contains(
        "agent_depot_webhook_verification_failures_total{forge=\"gitlab\",reason=\"missing_signature\"} 1"
    ));
    assert!(metrics_text.contains(
        "agent_depot_webhook_verification_failures_total{forge=\"gitlab\",reason=\"invalid_signature\"} 1"
    ));
    assert!(
        metrics_text
            .contains("agent_depot_reconcile_runs_total{result=\"ok\",trigger=\"webhook\"} 3")
    );

    // Clean shutdown must finish promptly even though periodic interval is 3600s.
    shutdown_tx.send(()).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("server shut down cleanly without waiting on periodic timer")
        .expect("server task join")
        .expect("server exited cleanly");
}
