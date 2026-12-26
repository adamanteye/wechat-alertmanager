//! External processes use isolated, synthetic data. No real WeChat login.
use std::{
    fs,
    io::{BufRead, BufReader},
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn simulator(dir: &Path, args: &[&str]) -> Result<(Process, Value)> {
    let mut p = Process(
        Command::new("wx-dev")
            .args(args)
            .arg("--data-dir")
            .arg(dir)
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut line = String::new();
    BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line)?;
    Ok((p, serde_json::from_str(&line)?))
}

fn free_addr() -> Result<String> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string())
}

async fn request(req: RequestBuilder) -> Result<Value> {
    let response = req.send().await?.error_for_status()?;
    Ok(response.json().await?)
}

async fn wait_for(get: RequestBuilder, done: impl Fn(&Value) -> bool) -> Result<()> {
    timeout(Duration::from_secs(180), async {
        loop {
            let state = request(get.try_clone().unwrap()).await?;
            if done(&state) {
                return Ok(());
            }
            if state["state"] == "failed" {
                bail!("simulator operation failed");
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .context("timed out waiting for simulator")?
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
            .replace("https://agent-wechat.example.com:7443", origin)
            .replace("replace-with-account-id", "demo"),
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

// A message may already be visible in the simulated chat before Alertmanager
// gets the final HTTP response. Check counters before stopping the processes.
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
async fn alertmanager_records_failed_request_and_retries() -> Result<()> {
    use axum::{Router, http::StatusCode, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let dir = tempfile::tempdir()?;
    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let agent = Router::new().route(
        "/v1/accounts/demo/sends",
        post(move || {
            let first = calls.fetch_add(1, Ordering::Relaxed) == 0;
            async move {
                if first {
                    (StatusCode::SERVICE_UNAVAILABLE, "unavailable")
                } else {
                    (
                        StatusCode::ACCEPTED,
                        r#"{"id":"demo-send","state":"accepted"}"#,
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, agent).await.unwrap() });
    let (_relay, _am, am) = start_pipeline(dir.path(), &origin, "test-agent-token", &http).await?;
    http.post(format!("http://{am}/api/v2/alerts"))
        .json(&json!([{"labels":{"alertname":"TestDeliveryFailure"}}]))
        .send()
        .await?
        .error_for_status()?;
    check_webhooks(&http, &am, 2, 1).await?;
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires wx-dev and alertmanager on PATH"]
async fn alertmanager_to_simulated_wechat() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let data = root.join("simulator");
    let (_remote, remote) = simulator(&data, &["upstream"])?;
    let address = remote["upstream"].as_str().unwrap();
    let (_hub, hub) = simulator(&data, &["hub", "--upstream", address])?;
    let origin = hub["endpoint"].as_str().unwrap();
    let owner = fs::read_to_string(hub["tokenFile"].as_str().unwrap())?;
    let control = fs::read_to_string(remote["controlTokenFile"].as_str().unwrap())?;
    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let account = format!("{origin}/v1/accounts/demo");
    let get = |url: &str| http.get(url).bearer_auth(owner.trim());
    let post = |url: &str| http.post(url).bearer_auth(owner.trim());
    request(post(&format!("{origin}/v1/accounts")).json(&json!({"id":"demo"}))).await?;
    let login = request(
        post(&format!("{account}/auth/login"))
            .header("Idempotency-Key", "test-login")
            .json(&json!({"strategy":"qr"})),
    )
    .await?;
    let status = format!(
        "{account}/account-operations/{}",
        login["id"].as_str().unwrap()
    );
    wait_for(get(&status), |r| r["state"] == "awaiting_scan").await?;
    request(
        http.post(format!("http://{address}/control"))
            .bearer_auth(control.trim())
            .json(&json!({"op":"login","account":"demo","status":"approved"})),
    )
    .await?;
    eprintln!("Waiting for simulator sign-in");
    wait_for(get(&status), |r| r["state"] == "succeeded").await?;
    eprintln!("Simulator ready");
    let token = request(
        post(&format!("{origin}/v1/tokens"))
            .json(&json!({"name":"relay","accounts":["demo"],"scopes":["send"]})),
    )
    .await?;
    let (_relay, _am, am) =
        start_pipeline(root, origin, token["token"].as_str().unwrap(), &http).await?;
    let start = DateTime::<Utc>::from(SystemTime::now() - Duration::from_secs(90));
    let messages = format!("{account}/threads/filehelper/messages");
    for (header, remaining, count) in [("[firing]", 600, 1), ("[resolved]", 0, 2)] {
        let end = DateTime::<Utc>::from(SystemTime::now() + Duration::from_secs(remaining));
        http.post(format!("http://{am}/api/v2/alerts"))
            .json(&json!([{
                "labels":{"alertname":"DiskAlmostFull","instance":"db-01","severity":"warning"},
                "annotations":{"summary":"Disk space low"}, "startsAt":start,"endsAt":end
            }]))
            .send()
            .await?
            .error_for_status()?;
        wait_for(get(&messages), |v| {
            v["items"].as_array().unwrap().iter().any(|msg| {
                let body = msg["body"].as_str().unwrap_or_default();
                body == format!("{header} DiskAlmostFull db-01 Disk space low")
            })
        })
        .await
        .with_context(|| format!("missing {header} in filehelper"))?;
        check_webhooks(&http, &am, count, 0).await?;
    }
    Ok(())
}
