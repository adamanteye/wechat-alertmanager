# wechat-alertmanager

Forward `{"text":"..."}` to WeChat through [agent-wechat](https://github.com/thisnick/agent-wechat).
Alertmanager formats the message. The relay sends the text unchanged.
The relay returns HTTP 200 once WeChat accepts the message.

## Setup

1. Sign in to agent-wechat. Save a token scoped to `send` for that account in
   `secrets/agent.token`. Store a separate random token in `secrets/webhook.token`.
2. Copy [relay.toml](examples/relay.toml) to `wechat-alertmanager.toml`.
   Set `agent_url`, `account_id` and `thread_id`. Use `filehelper` for testing.
3. Use the [custom webhook payload](examples/alertmanager.yml) in Alertmanager.
   Keep `toJson` so text starting with `[...]` stays a string. Point `credentials_file`
   at a copy of `secrets/webhook.token`.

```sh
cargo build --release --locked
./target/release/wechat-alertmanager --check
./target/release/wechat-alertmanager
```

`POST /webhook` uses the default route. `POST /webhook/ops` uses `[routes.ops]`.

## Container

Pushing a tag such as `0.1.0` publishes `ghcr.io/<owner>/wechat-alertmanager:0.1.0`
and `latest`. Mount the config and `secrets/` under `/etc/wechat-alertmanager/`,
readable by UID 65532. Set `listen` to `[::]:9095` for IPv6 or `0.0.0.0:9095` for IPv4.
