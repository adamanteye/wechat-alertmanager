use std::time::Duration;

use anyhow::{Result, ensure};
use reqwest::{RequestBuilder, Response};
use serde::Deserialize;
use serde_json::json;
use tokio::time::sleep;

use crate::config::Route;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendState {
    Queued,
    Submitting,
    Accepted,
    Failed,
    Cancelled,
    NeedsReview,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub id: String,
    pub state: SendState,
    account_id: Option<String>,
    destination: Option<String>,
    pub service_code: Option<i32>,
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
    serde_json::from_slice(&body).map_err(|_| anyhow::anyhow!("invalid send receipt"))
}

async fn request(builder: RequestBuilder, route: &Route, id: Option<&str>) -> Result<Receipt> {
    let response = builder
        .bearer_auth(&route.agent_token)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    let r = decode(response).await?;
    ensure!(
        !r.id.is_empty()
            && !matches!(r.id.as_str(), "." | "..")
            && !r.id.contains('/')
            && id.is_none_or(|id| r.id == id)
            && r.account_id.as_ref().is_none_or(|a| a == &route.account_id)
            && r.destination.as_ref().is_none_or(|d| d == &route.thread_id),
        "send receipt identity mismatch"
    );
    Ok(r)
}

pub async fn send(route: &Route, key: &str, text: &str) -> Result<Receipt> {
    let post = route
        .client
        .post(route.sends_url.clone())
        .header("Idempotency-Key", key)
        .json(&json!({"threadId": route.thread_id, "text": text}));
    let mut receipt = request(post, route, None).await?;

    // Admission (HTTP 202) and acceptance by WeChat are different events.
    let mut lookup = route.sends_url.clone();
    lookup.path_segments_mut().unwrap().push(&receipt.id);
    let mut delay = Duration::from_millis(150);
    while matches!(receipt.state, SendState::Queued | SendState::Submitting) {
        sleep(delay).await;
        receipt = request(route.client.get(lookup.clone()), route, Some(&receipt.id)).await?;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
    Ok(receipt)
}
