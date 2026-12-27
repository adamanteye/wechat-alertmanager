//! External processes use isolated, synthetic data. No real WeChat login.
use std::{
    fs,
    net::TcpListener,
    path::Path,
    process::{Child, Command},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_addr() -> Result<String> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string())
}

async fn start_pipeline(
    root: &Path,
    origin: &str,
    agent_token: &str,
    http: &Client,
) -> Result<(Process, Process, String)> {
    fs::create_dir(root.join("secrets"))?;
    fs::write(root.join("secrets/agent.token"), agent_token)?;
    fs::write(root.join("secrets/webhook.token"), "test-webhook-token")?;

    let relay = free_addr()?;
    fs::write(
        root.join("wechat-alertmanager.toml"),
        include_str!("../examples/relay.toml")
            .replace("127.0.0.1:9095", &relay)
            .replace("http://127.0.0.1:8080", origin),
    )?;
    let relay_process = Process(
        Command::new(env!("CARGO_BIN_EXE_wechat-alertmanager"))
            .arg("--config")
            .arg(root.join("wechat-alertmanager.toml"))
            .current_dir(root.join("secrets"))
            .env("TMPDIR", root.join("does-not-exist"))
            .spawn()?,
    );
    let am = free_addr()?;
    fs::write(
        root.join("alertmanager.yml"),
        include_str!("../examples/alertmanager.yml")
            .replace("127.0.0.1:9095", &relay)
            .replace("30s", "1s")
            .replace("5m", "3s"),
    )?;
    let am_process = Process(
        Command::new("alertmanager")
            .current_dir(root)
            .args([
                "--config.file=alertmanager.yml",
                "--cluster.listen-address=",
                "--log.level=warn",
            ])
            .arg(format!("--web.listen-address={am}"))
            .spawn()?,
    );
    timeout(Duration::from_secs(10), async {
        while !http
            .get(format!("http://{am}/-/ready"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("Alertmanager did not become ready")?;

    Ok((relay_process, am_process, am))
}

// Check the result recorded by Alertmanager, including any retry.
async fn check_webhooks(http: &Client, am: &str, total: u32, failed: u32) -> Result<()> {
    let counter = |name, count| {
        format!("alertmanager_notification_{name}{{integration=\"webhook\"}} {count}")
    };
    let requests = counter("latency_seconds_count", total);
    let errors = counter("requests_failed_total", failed);
    timeout(Duration::from_secs(12), async {
        loop {
            let metrics = http
                .get(format!("http://{am}/metrics"))
                .send()
                .await?
                .text()
                .await?;
            if metrics.lines().any(|line| line == requests)
                && metrics.lines().any(|line| line == errors)
            {
                return Ok::<_, reqwest::Error>(());
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("Alertmanager did not record the expected webhook results")??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires alertmanager on PATH"]
async fn alertmanager_retries_and_delivers_firing_and_resolved_text() -> Result<()> {
    use axum::{
        Router,
        body::to_bytes,
        extract::Request,
        http::StatusCode,
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex};

    const ACCOUNT: &str = "00000000-0000-4000-8000-000000000001";
    const MESSAGE: &str = "11111111-1111-4111-8111-111111111111";
    let posts = Arc::new(Mutex::new(Vec::new()));
    let calls = posts.clone();
    let agent = Router::new()
        .route(
            &format!("/v1/accounts/{ACCOUNT}/messages"),
            post(move |req: Request| {
                let calls = calls.clone();
                async move {
                    assert_eq!(req.headers()["authorization"], "Bearer test-agent-token");
                    let key = req.headers()["idempotency-key"]
                        .to_str()
                        .unwrap()
                        .to_owned();
                    let bytes = to_bytes(req.into_body(), 8192).await.unwrap();
                    let body: Value = serde_json::from_slice(&bytes).unwrap();
                    let mut calls = calls.lock().unwrap();
                    calls.push((key, body));
                    if calls.len() == 1 {
                        return (StatusCode::SERVICE_UNAVAILABLE, "unavailable".to_owned());
                    }
                    (
                        StatusCode::ACCEPTED,
                        json!({
                            "id": MESSAGE, "account_id": ACCOUNT, "status": "queued"
                        })
                        .to_string(),
                    )
                }
            }),
        )
        .route(
            &format!("/v1/messages/{MESSAGE}"),
            get(|req: Request| async move {
                assert_eq!(req.headers()["authorization"], "Bearer test-agent-token");
                json!({
                    "id": MESSAGE, "account_id": ACCOUNT, "status":"accepted","server_id":"123"
                })
                .to_string()
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let dir = tempfile::tempdir()?;
    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let pipeline = async {
        let (_relay, _am, am) =
            start_pipeline(dir.path(), &origin, "test-agent-token", &http).await?;
        let start = DateTime::<Utc>::from(SystemTime::now() - Duration::from_secs(90));
        for (remaining, count) in [(600, 2), (0, 3)] {
            let end = DateTime::<Utc>::from(SystemTime::now() + Duration::from_secs(remaining));
            http.post(format!("http://{am}/api/v2/alerts"))
                .json(&json!([{
                    "labels":{"alertname":"DiskAlmostFull","instance":"db-01","severity":"warning"},
                    "annotations":{"summary":"Disk space low"}, "startsAt":start,"endsAt":end
                }]))
                .send()
                .await?
                .error_for_status()?;
            check_webhooks(&http, &am, count, 1).await?;
        }
        let calls = posts.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].1, calls[1].1);
        assert_ne!(calls[1].0, calls[2].0);
        for (call, status) in calls[1..].iter().zip(["firing", "resolved"]) {
            assert_eq!(
                call.1,
                json!({"type":"text","to":"filehelper",
                "text":format!("[{status}] DiskAlmostFull db-01 Disk space low")})
            );
        }
        Ok(())
    };
    tokio::select! {
        result = pipeline => result,
        result = axum::serve(listener, agent) => anyhow::bail!("mock agent stopped: {result:?}"),
    }
}
