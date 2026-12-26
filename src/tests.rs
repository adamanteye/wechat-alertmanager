use super::*;
use reqwest::Client;
use serde_json::{Value, json};
use std::{collections::VecDeque, fs, sync::Mutex};

type Response = (StatusCode, String);

struct Call {
    path: String,
    auth: String,
    key: Option<String>,
    body: Value,
}

struct Fixture {
    calls: Arc<Mutex<Vec<Call>>>,
    url: String,
}

async fn spawn(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn receipt(state: &str) -> Response {
    (
        StatusCode::ACCEPTED,
        json!({"id":"s1","state":state}).to_string(),
    )
}

fn sample() -> Value {
    serde_json::from_str(include_str!("../examples/firing.json")).unwrap()
}

impl Fixture {
    async fn new(replies: Vec<Response>) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let agent = spawn(Router::new().fallback(move |req: Request| {
            let log = seen.clone();
            let q = queue.clone();
            async move {
                let (parts, body) = req.into_parts();
                let data = to_bytes(body, 8192).await.unwrap();
                log.lock().unwrap().push(Call {
                    path: format!("{} {}", parts.method, parts.uri),
                    auth: parts.headers[AUTHORIZATION].to_str().unwrap().to_owned(),
                    key: parts
                        .headers
                        .get("Idempotency-Key")
                        .map(|v| v.to_str().unwrap().to_owned()),
                    body: serde_json::from_slice(&data).unwrap_or_default(),
                });
                let result = q
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected agent call");
                if result.1 == "timeout" {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                result
            }
        }))
        .await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for key in ["a-in", "a-out", "b-in", "b-out"] {
            fs::write(root.join(key), format!("{key}\n")).unwrap();
        }
        fs::write(
            root.join("relay.toml"),
            format!(
                r#"
            [routes.default]
            agent_url = "{agent}"
            account_id = "a"
            thread_id = "filehelper"
            agent_token_file = "a-out"
            webhook_token_file = "a-in"

            [routes.ops]
            agent_url = "{agent}"
            account_id = "b"
            thread_id = "ops@chatroom"
            agent_token_file = "b-out"
            webhook_token_file = "b-in"
        "#
            ),
        )
        .unwrap();
        let mut config = Config::load(&root.join("relay.toml")).unwrap();
        config.timeout = Duration::from_millis(900);
        // No configuration or state directory remains when a request arrives.
        dir.close().unwrap();
        Self {
            calls,
            url: spawn(router(config)).await,
        }
    }

    async fn post(&self, path: &str, token: &str, body: &Value) -> StatusCode {
        Client::new()
            .post(format!("{}{path}", self.url))
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .unwrap()
            .status()
    }

    async fn deliver(&self, body: &Value) -> StatusCode {
        self.post("/webhook", "a-in", body).await
    }
}

#[tokio::test]
async fn submits_once_and_checks_the_receipt_on_every_webhook() {
    let f = Fixture::new(vec![
        receipt("queued"),
        receipt("submitting"),
        receipt("accepted"),
        receipt("accepted"),
        receipt("accepted"),
    ])
    .await;
    let mut alert = sample();
    assert_eq!(f.deliver(&alert).await, 200);
    assert_eq!(f.deliver(&alert).await, 200);
    assert_eq!(f.calls.lock().unwrap().len(), 4);
    alert["status"] = json!("resolved");
    alert["alerts"][0]["status"] = json!("resolved");
    assert_eq!(f.deliver(&alert).await, 200);
    let calls = f.calls.lock().unwrap();
    assert!(calls.iter().all(|c| c.auth == "Bearer a-out"));
    assert_eq!(calls[0].path, "POST /v1/accounts/a/sends");
    assert_eq!(calls[0].body["threadId"], "filehelper");
    assert!(
        calls[0].body["text"]
            .as_str()
            .unwrap()
            .contains("磁盘可用空间")
    );
    assert_eq!(calls[1].path, "GET /v1/accounts/a/sends/s1");
    assert_eq!(calls[2].path, calls[1].path);
    assert_eq!(calls[3].path, calls[0].path);
    assert_ne!(calls[0].key, calls[4].key);
    assert!(calls[4].body["text"].as_str().unwrap().contains("【恢复】"));
}

#[tokio::test]
async fn isolates_routes_and_rejects_invalid_input_before_forwarding() {
    let f = Fixture::new(vec![receipt("accepted"), receipt("accepted")]).await;
    let mut alert = sample();
    alert["receiver"] = json!("ops");
    alert["threadId"] = json!("malicious");
    assert_eq!(f.post("/webhook/ops", "a-in", &alert).await, 401);
    assert_eq!(f.post("/webhook/unknown", "a-in", &alert).await, 404);
    assert_eq!(
        f.deliver(&json!({"alerts":[],"status":"firing"})).await,
        400
    );
    assert_eq!(f.deliver(&json!({"test":"x".repeat(1024*1024)})).await, 413);
    assert_eq!(f.deliver(&alert).await, 200);
    assert_eq!(f.post("/webhook/ops", "b-in", &alert).await, 200);
    let calls = f.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].body["threadId"], "filehelper");
    assert_eq!(calls[1].path, "POST /v1/accounts/b/sends");
    assert_eq!(calls[1].auth, "Bearer b-out");
    assert_eq!(calls[1].body["threadId"], "ops@chatroom");
    assert_ne!(calls[0].key, calls[1].key);
}

#[tokio::test]
async fn reports_failures_immediately_without_retrying_or_caching() {
    let f = Fixture::new(vec![
        (StatusCode::TOO_MANY_REQUESTS, "busy".into()),
        (
            StatusCode::ACCEPTED,
            r#"{"state":"accepted","id":"s1","accountId":"wrong"}"#.into(),
        ),
        receipt("queued"),
        receipt("failed"),
        receipt("cancelled"),
        receipt("needs_review"),
        (StatusCode::OK, "timeout".into()),
        receipt("accepted"),
    ])
    .await;
    let alert = sample();
    for expected in [502, 502, 502, 502, 409, 504, 200] {
        assert_eq!(f.deliver(&alert).await, expected);
    }
    let calls = f.calls.lock().unwrap();
    assert_eq!(calls.len(), 8);
    assert_eq!(calls[3].path, "GET /v1/accounts/a/sends/s1");
    assert_eq!(
        calls.iter().filter(|c| c.path.starts_with("POST ")).count(),
        7
    );
}

#[tokio::test]
async fn long_mixed_group_is_bounded_and_stable() {
    let f = Fixture::new(vec![receipt("accepted"), receipt("accepted")]).await;
    let mut payload = sample();
    payload["truncatedAlerts"] = json!(13);
    let mut alert = payload["alerts"][0].clone();
    alert["annotations"]["description"] = json!("💻".repeat(250));
    let mut alerts = vec![alert; 20];
    alerts[0]["status"] = json!("resolved");
    payload["alerts"] = json!(alerts);
    assert_eq!(f.deliver(&payload).await, 200);
    payload["alerts"].as_array_mut().unwrap().reverse();
    assert_eq!(f.deliver(&payload).await, 200);
    let calls = f.calls.lock().unwrap();
    assert_eq!(calls[0].body, calls[1].body);
    let txt = calls[1].body["text"].as_str().unwrap();
    assert!(txt.len() <= 3800 && txt.contains("未展示"));
    assert!(txt.contains("告警中 19 · 已恢复 1") && txt.contains("已省略 13 条"));
}

#[test]
fn stateless_keys_are_stable_within_a_window_and_allow_reminders() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.toml");
    fs::create_dir(dir.path().join("secrets")).unwrap();
    fs::write(dir.path().join("secrets/agent.token"), "agent").unwrap();
    fs::write(dir.path().join("secrets/webhook.token"), "webhook").unwrap();
    fs::write(&path, include_str!("../examples/relay.toml")).unwrap();
    let key = |alert: Value, now| {
        let config = Config::load(&path).unwrap();
        serde_json::from_value::<Notification>(alert)
            .unwrap()
            .prepare("default", &config.routes["default"])
            .unwrap()
            .idempotency_key(now, 120)
    };
    let first = key(sample(), 120);
    let mut alert = sample();
    alert["alerts"][0]["endsAt"] = json!("2026-12-01T09:00:00Z");
    assert_eq!(first, key(alert.clone(), 239));
    assert_ne!(first, key(alert.clone(), 240));
    alert["alerts"][0]["status"] = json!("resolved");
    alert["status"] = json!("resolved");
    assert_ne!(first, key(alert, 120));
}

#[test]
fn rejects_unknown_configuration_and_reused_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.toml");
    let template = include_str!("../examples/relay.toml");
    fs::create_dir(dir.path().join("secrets")).unwrap();
    for name in ["webhook.token", "agent.token"] {
        fs::write(dir.path().join("secrets").join(name), "identical").unwrap();
    }
    fs::write(&path, template).unwrap();
    assert!(Config::load(&path).is_err());
    fs::write(dir.path().join("secrets/agent.token"), "distinct").unwrap();
    assert!(Config::load(&path).is_ok());
    fs::write(&path, template.replace("agent_url =", "# agent_url =")).unwrap();
    assert!(Config::load(&path).is_err());
    fs::write(&path, format!("typo = true\n{template}")).unwrap();
    assert!(Config::load(&path).is_err());
}
