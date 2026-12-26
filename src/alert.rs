use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::Route;

type Labels = BTreeMap<String, String>;
const MAX_TEXT_BYTES: usize = 3800;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
enum Status {
    Firing,
    Resolved,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
struct Alert {
    status: Status,
    #[serde(default)]
    labels: Labels,
    #[serde(default)]
    annotations: Labels,
    starts_at: Option<DateTime<Utc>>,
    ends_at: Option<DateTime<Utc>>,
    fingerprint: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Notification {
    version: Option<String>,
    status: Status,
    receiver: Option<String>,
    group_key: Option<String>,
    #[serde(default)]
    group_labels: Labels,
    #[serde(default)]
    common_labels: Labels,
    #[serde(default)]
    common_annotations: Labels,
    #[serde(default)]
    truncated_alerts: u64,
    #[serde(rename = "externalURL")]
    external_url: Option<String>,
    alerts: Vec<Alert>,
}

pub struct Message {
    fingerprint: String,
    pub text: String,
}

impl Message {
    // Replicas derive the same key without local state. A later repeat
    // notification must not be suppressed by the Hub's long key retention.
    pub fn idempotency_key(&self, unix_secs: u64, window_secs: u32) -> String {
        let slot = unix_secs / u64::from(window_secs);
        format!("am-{slot}-{}", self.fingerprint)
    }
}

// Keep an oversized annotation from obscuring the rest of the group.
fn line(s: &str, max_chars: usize) -> String {
    let mut chars = s
        .trim()
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c });
    let mut result: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        result.push('…');
    }
    result
}

impl Notification {
    pub fn prepare(mut self, name: &str, route: &Route) -> Result<Message, &'static str> {
        if self.version.as_deref().is_some_and(|v| v != "4") || self.alerts.is_empty() {
            return Err("expected Alertmanager v4 with at least one alert");
        }
        for alert in &mut self.alerts {
            // Prometheus can extend the end time while the same alert is firing.
            if alert.status == Status::Firing {
                alert.ends_at = None;
            }
        }
        // Reordering the same group must not change the key or the posted bytes.
        self.alerts.sort_unstable();
        let text = self.render();
        let canonical = serde_json::to_vec(&(
            name,
            route.sends_url.as_str(),
            &route.thread_id,
            &self,
            &text,
        ))
        .expect("notification contains only JSON values");
        let fingerprint = format!("{:x}", Sha256::digest(canonical));
        Ok(Message { fingerprint, text })
    }

    fn render(&self) -> String {
        let firing = self
            .alerts
            .iter()
            .filter(|a| a.status == Status::Firing)
            .count();
        let resolved = self.alerts.len() - firing;
        let title = match self.status {
            Status::Firing => "告警",
            Status::Resolved => "恢复",
        };
        let mut text = format!("【{title}】告警中 {firing} · 已恢复 {resolved}");
        if self.truncated_alerts > 0 {
            text.push_str(&format!(
                "\nAlertmanager 已省略 {} 条",
                self.truncated_alerts
            ));
        }
        let link = self
            .external_url
            .as_deref()
            .filter(|url| {
                url.len() <= 350
                    && !url.contains(char::is_whitespace)
                    && (url.starts_with("https://") || url.starts_with("http://"))
            })
            .map(|url| format!("\n{url}"))
            .unwrap_or_default();
        for (i, alert) in self.alerts.iter().enumerate() {
            let entry = self.entry(alert);
            // Reserve space for the omission notice even on a full message.
            if text.len() + entry.len() + link.len() + 64 > MAX_TEXT_BYTES {
                text.push_str(&format!("\n… 另有 {} 条未展示", self.alerts.len() - i));
                break;
            }
            text.push_str(&entry);
        }
        text.push_str(&link);
        text
    }

    fn entry(&self, a: &Alert) -> String {
        let label = |key: &str| {
            a.labels
                .get(key)
                .or_else(|| self.common_labels.get(key))
                .or_else(|| self.group_labels.get(key))
                .map(String::as_str)
                .filter(|s| !s.is_empty())
        };
        let note = |key: &str| {
            a.annotations
                .get(key)
                .or_else(|| self.common_annotations.get(key))
                .map(String::as_str)
                .filter(|s| !s.is_empty())
        };
        let (state, when) = match a.status {
            Status::Firing => ("🔴", a.starts_at),
            Status::Resolved => ("🟢", a.ends_at),
        };
        let name = label("alertname").unwrap_or("Alert");
        let mut s = format!("\n\n{state} {}", line(name, 80));
        if let Some(level) = label("severity") {
            s.push_str(&format!(" [{}]", line(level, 24)));
        }
        let targets = ["cluster", "namespace", "job", "instance", "pod"]
            .into_iter()
            .filter_map(label)
            .map(|v| line(v, 48))
            .collect::<Vec<_>>();
        if !targets.is_empty() {
            s.push_str(&format!("\n{}", targets.join(" / ")));
        }
        let summary = note("summary").or_else(|| note("message"));
        if let Some(v) = summary {
            s.push_str(&format!("\n{}", line(v, 100)));
        }
        if let Some(v) = note("description").filter(|v| Some(*v) != summary) {
            s.push_str(&format!("\n{}", line(v, 180)));
        }
        if let Some(t) = when {
            s.push_str(&format!("\n{}", t.format("%Y-%m-%d %H:%M:%S UTC")));
        }
        s
    }
}
