mod agent;
mod config;

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use axum::{
    Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    routing::{get, post},
};
use clap::Parser;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, time::timeout};
use tracing::{error, info, warn};

use agent::SendState;
use config::Config;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    #[arg(short, long, default_value = "wechat-alertmanager.toml")]
    config: PathBuf,
    /// Validate the configuration and token files without opening a listener.
    #[arg(long)]
    check: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Webhook {
    text: String,
}

fn idempotency_key(name: &str, route: &config::Route, text: &str, now: u64, window: u32) -> String {
    let slot = now / u64::from(window);
    let payload = serde_json::to_vec(&(name, route.sends_url.as_str(), &route.thread_id, text))
        .expect("strings serialize to JSON");
    format!("am-{slot}-{:x}", Sha256::digest(payload))
}

type Reply = (StatusCode, &'static str);

fn router(config: Config) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .route("/webhook", post(receive))
        .route("/webhook/{name}", post(receive))
        .with_state(Arc::new(config))
}

async fn receive(
    State(config): State<Arc<Config>>,
    route_name: Option<Path<String>>,
    req: Request,
) -> Reply {
    let name = route_name
        .as_deref()
        .map(String::as_str)
        .unwrap_or("default");
    let Some(route) = config.routes.get(name) else {
        return (StatusCode::NOT_FOUND, "unknown route");
    };
    let token = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.as_bytes().strip_prefix(b"Bearer "));
    if !token.is_some_and(|token| route.authorized(token)) {
        return (StatusCode::UNAUTHORIZED, "invalid webhook credentials");
    }
    let body = match timeout(
        Duration::from_secs(5),
        to_bytes(req.into_body(), 1024 * 1024),
    )
    .await
    {
        Err(_) => return (StatusCode::REQUEST_TIMEOUT, "webhook body timeout"),
        Ok(Err(_)) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                "cannot read webhook body (limit 1 MiB)",
            );
        }
        Ok(Ok(body)) => body,
    };
    // Serde also accepts a positional array for a struct.
    if !body.trim_ascii_start().starts_with(b"{") {
        return (StatusCode::BAD_REQUEST, "expected a JSON object");
    }
    let Ok(Webhook { text }) = serde_json::from_slice(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            "expected a JSON object with only a text field",
        );
    };
    if text.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, "empty text");
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let key = idempotency_key(name, route, &text, now.as_secs(), config.dedup_secs);
    let send = agent::send(route, &key, &text);
    let receipt = match timeout(config.timeout, send).await {
        Ok(Ok(receipt)) => receipt,
        Ok(Err(err)) => {
            warn!(route = name, error = %err, "delivery unconfirmed");
            return (StatusCode::BAD_GATEWAY, "delivery unconfirmed");
        }
        Err(_) => {
            warn!(route = name, "agent-wechat timed out");
            return (StatusCode::GATEWAY_TIMEOUT, "delivery timed out");
        }
    };
    match receipt.state {
        SendState::Accepted => {
            info!(route = name, send_id = %receipt.id, "accepted by WeChat");
            (StatusCode::OK, "accepted")
        }
        SendState::NeedsReview => {
            error!(route = name, send_id = %receipt.id, "check delivery manually");
            (
                StatusCode::CONFLICT,
                "needs_review: check the chat before resending",
            )
        }
        SendState::Failed | SendState::Cancelled => {
            error!(route = name, send_id = %receipt.id, service_code = ?receipt.service_code, "send rejected or cancelled");
            (StatusCode::BAD_GATEWAY, "send rejected or cancelled")
        }
        SendState::Queued | SendState::Submitting => unreachable!("send polls until terminal"),
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => (),
            _ = tokio::signal::ctrl_c() => (),
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    if args.check {
        info!(routes = config.routes.len(), "configuration valid");
        return Ok(());
    }
    let listener = TcpListener::bind(config.listen).await?;
    let app = router(config);
    info!(listen = %listener.local_addr()?, "wechat-alertmanager ready");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
