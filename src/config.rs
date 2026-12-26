use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use reqwest::{Certificate, Client, Url, redirect, retry};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

pub struct Config {
    pub listen: SocketAddr,
    pub timeout: Duration,
    pub dedup_secs: u32,
    pub routes: HashMap<String, Route>,
}

pub struct Route {
    pub client: Client,
    pub sends_url: Url,
    pub account_id: String,
    pub thread_id: String,
    pub agent_token: String,
    webhook_hash: [u8; 32],
}

impl Route {
    pub fn authorized(&self, bearer: &[u8]) -> bool {
        self.webhook_hash.ct_eq(&Sha256::digest(bearer)).into()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    listen: Option<SocketAddr>,
    timeout_secs: Option<u64>,
    dedup_secs: Option<u32>,
    routes: HashMap<String, SettingsRoute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SettingsRoute {
    agent_url: String,
    agent_ca_file: Option<PathBuf>,
    account_id: String,
    thread_id: String,
    agent_token_file: PathBuf,
    webhook_token_file: PathBuf,
}

fn secret(path: &Path) -> Result<String> {
    let contents = fs::read_to_string(path)
        .with_context(|| format!("cannot read token file {}", path.display()))?;
    let token = contents.trim();
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "expected a single token in {}",
        path.display()
    );
    Ok(token.to_owned())
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let dir = path.parent().context("invalid config path")?;
        let settings: Settings = toml::from_str(
            &fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?,
        )?;
        let timeout = settings.timeout_secs.unwrap_or(10);
        let dedup_secs = settings.dedup_secs.unwrap_or(120);
        ensure!((1..=300).contains(&timeout), "timeout_secs must be 1..300");
        ensure!(dedup_secs > 0, "dedup_secs must be positive");
        ensure!(
            !settings.routes.is_empty(),
            "configure at least one webhook route"
        );

        let mut routes = HashMap::new();
        for (name, raw) in settings.routes {
            ensure!(
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
                "invalid route name: {name}"
            );
            let route = raw
                .load(dir)
                .with_context(|| format!("invalid route {name}"))?;
            routes.insert(name, route);
        }
        Ok(Self {
            listen: settings.listen.unwrap_or(([127, 0, 0, 1], 9095).into()),
            timeout: Duration::from_secs(timeout),
            dedup_secs,
            routes,
        })
    }
}

impl SettingsRoute {
    fn load(self, dir: &Path) -> Result<Route> {
        let mut url = Url::parse(&self.agent_url)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path() == "/",
            "agent_url must be an HTTP(S) origin without /v1 or credentials"
        );
        ensure!(
            !self.account_id.trim().is_empty()
                && !matches!(self.account_id.as_str(), "." | ".." | "*")
                && !self.account_id.contains('/')
                && !self.thread_id.trim().is_empty(),
            "account_id and thread_id must identify a single destination"
        );
        url.path_segments_mut()
            .unwrap()
            .extend(["v1", "accounts", &self.account_id, "sends"]);
        let agent_token = secret(&dir.join(self.agent_token_file))?;
        let webhook_token = secret(&dir.join(self.webhook_token_file))?;
        ensure!(
            agent_token != webhook_token,
            "use different webhook and agent tokens"
        );
        // Trust an internal Hub CA only for this route. Never replay a POST
        // on a redirect or retry a failed submission inside the HTTP client.
        let mut client = Client::builder()
            .redirect(redirect::Policy::none())
            .retry(retry::never())
            .no_proxy();
        if let Some(path) = self.agent_ca_file {
            ensure!(url.scheme() == "https", "agent_ca_file requires HTTPS");
            let certs = Certificate::from_pem_bundle(&fs::read(dir.join(path))?)?;
            ensure!(!certs.is_empty(), "empty agent CA certificate bundle");
            for cert in certs {
                client = client.add_root_certificate(cert);
            }
        }
        Ok(Route {
            client: client.build()?,
            sends_url: url,
            account_id: self.account_id,
            thread_id: self.thread_id,
            agent_token,
            webhook_hash: Sha256::digest(webhook_token.as_bytes()).into(),
        })
    }
}
