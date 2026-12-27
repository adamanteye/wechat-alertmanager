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

const A: &str = "00000000-0000-4000-8000-000000000001";
const B: &str = "00000000-0000-4000-8000-000000000002";
const MESSAGE: &str = "11111111-1111-4111-8111-111111111111";

fn receipt_for(account: &str, status: &str) -> Response {
    let code = if status == "queued" {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    (
        code,
        json!({
            "id": MESSAGE,
            "account_id": account,
            "status": status,
            "server_id": (status == "accepted").then_some("42"),
            "reason": null
        })
        .to_string(),
    )
}

fn receipt(status: &str) -> Response {
    receipt_for(A, status)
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
            account_id = "{A}"
            thread_id = "filehelper"
            agent_token_file = "a-out"
            webhook_token_file = "a-in"

            [routes.ops]
            agent_url = "{agent}"
            account_id = "{B}"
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
        receipt("sending"),
        receipt("accepted"),
        receipt("accepted"),
        receipt("accepted"),
    ])
    .await;
    let message = sample();
    assert_eq!(f.deliver(&message).await, 200);
    assert_eq!(f.deliver(&message).await, 200);
    assert_eq!(f.calls.lock().unwrap().len(), 4);
    let resolved = "  [resolved] db-01 /tmp (30.0 h)\n磁盘已恢复 ✅\n";
    assert_eq!(f.deliver(&json!({"text": resolved})).await, 200);
    let calls = f.calls.lock().unwrap();
    assert!(calls.iter().all(|c| c.auth == "Bearer a-out"));
    assert_eq!(calls[0].path, format!("POST /v1/accounts/{A}/messages"));
    assert_eq!(
        calls[0].body,
        json!({"type":"text","to":"filehelper", "text":message["text"]})
    );
    assert_eq!(calls[1].path, format!("GET /v1/messages/{MESSAGE}"));
    assert_eq!(calls[2].path, calls[1].path);
    assert!(calls[0].key.as_ref().unwrap().starts_with("am-"));
    assert!(calls[1].key.is_none() && calls[2].key.is_none());
    assert_eq!(calls[3].path, calls[0].path);
    assert_ne!(calls[0].key, calls[4].key);
    assert_eq!(calls[4].body["text"], resolved);
}

#[tokio::test]
async fn isolates_routes_and_rejects_invalid_input_before_forwarding() {
    let f = Fixture::new(vec![receipt("accepted"), receipt_for(B, "accepted")]).await;
    let alert = sample();
    assert_eq!(f.post("/webhook/ops", "a-in", &alert).await, 401);
    assert_eq!(f.post("/webhook/unknown", "a-in", &alert).await, 404);
    for invalid in [
        json!({"alerts":[],"status":"firing"}),
        json!({"text":"hello","to":"malicious"}),
        json!({"text":["tjjk"]}),
        json!(["hello"]),
        json!({"text":null}),
        json!({"text":" \n\t"}),
    ] {
        assert_eq!(f.deliver(&invalid).await, 400);
    }
    assert_eq!(f.deliver(&json!({"test":"x".repeat(1024*1024)})).await, 413);
    assert_eq!(f.deliver(&alert).await, 200);
    assert_eq!(f.post("/webhook/ops", "b-in", &alert).await, 200);
    let calls = f.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].body["to"], "filehelper");
    assert_eq!(calls[1].path, format!("POST /v1/accounts/{B}/messages"));
    assert_eq!(calls[1].auth, "Bearer b-out");
    assert_eq!(calls[1].body["to"], "ops@chatroom");
    assert_ne!(calls[0].key, calls[1].key);
}

#[tokio::test]
async fn reports_failures_immediately_without_retrying_or_caching() {
    let f = Fixture::new(vec![
        (StatusCode::TOO_MANY_REQUESTS, "busy".into()),
        receipt_for(B, "accepted"),
        receipt("queued"),
        receipt("failed"),
        receipt("rejected"),
        receipt("unknown"),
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
    assert_eq!(calls[3].path, format!("GET /v1/messages/{MESSAGE}"));
    assert_eq!(
        calls.iter().filter(|c| c.path.starts_with("POST ")).count(),
        7
    );
}

#[tokio::test]
async fn refuses_mismatched_or_incomplete_receipts() {
    let (_, accepted) = receipt("accepted");
    let f = Fixture::new(vec![
        receipt("queued"),
        (StatusCode::OK, accepted.replace(MESSAGE, B)),
        receipt("queued"),
        receipt_for(B, "accepted"),
        (
            StatusCode::OK,
            json!({"id": MESSAGE, "account_id": A, "status":"accepted"}).to_string(),
        ),
        (
            StatusCode::OK,
            json!({"id": MESSAGE, "status":"accepted", "server_id":"42"}).to_string(),
        ),
    ])
    .await;
    for _ in 0..4 {
        assert_eq!(f.deliver(&sample()).await, 502);
    }
    assert_eq!(f.calls.lock().unwrap().len(), 6);
}

#[test]
fn stateless_keys_are_stable_within_a_window_and_allow_reminders() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.toml");
    fs::create_dir(dir.path().join("secrets")).unwrap();
    fs::write(dir.path().join("secrets/agent.token"), "agent").unwrap();
    fs::write(dir.path().join("secrets/webhook.token"), "webhook").unwrap();
    fs::write(&path, include_str!("../examples/relay.toml")).unwrap();
    let config = Config::load(&path).unwrap();
    let route = &config.routes["default"];
    let key = |name, text, now| idempotency_key(name, route, text, now, 120);
    let first = key("default", "disk full", 120);
    assert_eq!(first, key("default", "disk full", 239));
    assert_ne!(first, key("default", "disk full", 240));
    assert_ne!(first, key("default", "disk recovered", 120));
    assert_ne!(first, key("ops", "disk full", 120));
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
    fs::write(&path, template.replace(A, "old-profile")).unwrap();
    assert!(Config::load(&path).is_err());
    fs::write(&path, template.replace("agent_url =", "# agent_url =")).unwrap();
    assert!(Config::load(&path).is_err());
    fs::write(&path, format!("typo = true\n{template}")).unwrap();
    assert!(Config::load(&path).is_err());
}
