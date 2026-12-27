use std::time::Duration;

use anyhow::{Result, ensure};
use reqwest::{RequestBuilder, Response};
use serde::Deserialize;
use serde_json::json;
use tokio::time::sleep;
use uuid::Uuid;

use crate::config::Route;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendState {
    Queued,
    Sending,
    Accepted,
    Rejected,
    Failed,
    Unknown,
}

#[derive(Deserialize)]
pub struct Receipt {
    pub id: Uuid,
    pub status: SendState,
    account_id: Uuid,
    server_id: Option<String>,
}

async fn decode(mut response: Response) -> Result<Receipt> {
    ensure!(
        response.status().is_success(),
        "agent-wechat returned {}",
        response.status()
    );
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= 65536,
            "oversized agent-wechat response"
        );
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| anyhow::anyhow!("invalid message receipt"))
}

async fn request(builder: RequestBuilder, route: &Route, id: Option<Uuid>) -> Result<Receipt> {
    let response = builder
        .bearer_auth(&route.agent_token)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    let r = decode(response).await?;
    ensure!(
        r.account_id == route.account_id && id.is_none_or(|id| r.id == id),
        "message receipt identity mismatch"
    );
    if matches!(r.status, SendState::Accepted) {
        ensure!(
            r.server_id.as_deref().is_some_and(|s| !s.is_empty()),
            "missing WeChat message ID"
        );
    }
    Ok(r)
}

pub async fn send(route: &Route, key: &str, text: &str) -> Result<Receipt> {
    let post = route
        .client
        .post(route.messages_url.clone())
        .header("Idempotency-Key", key)
        .json(&json!({"type": "text", "to": route.thread_id, "text": text}));
    let mut receipt = request(post, route, None).await?;

    // Poll the original message even if another replica accepted the webhook.
    let lookup = route
        .messages_url
        .join(&format!("/v1/messages/{}", receipt.id))?;
    let mut delay = Duration::from_millis(150);
    while matches!(receipt.status, SendState::Queued | SendState::Sending) {
        sleep(delay).await;
        receipt = request(route.client.get(lookup.clone()), route, Some(receipt.id)).await?;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
    Ok(receipt)
}
