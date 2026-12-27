# wechat-alertmanager

Forward Alertmanager's `{"text":"..."}` unchanged through
[agent-wechat](https://github.com/adamanteye/agent-wechat). The relay polls the
queued message and returns HTTP 200 once WeChat accepts it. An unknown delivery
returns HTTP 409 so you can check the chat before resending.

## Setup

1. Copy [relay.toml](examples/relay.toml) to `wechat-alertmanager.toml`.
   Set `agent_url` to the service origin, `account_id` to the UUID from
   `GET /v1/accounts`, and `thread_id` to a WeChat username or group ID.
2. Put agent-wechat's `API_TOKEN` in `secrets/agent.token`. It grants access
   to all accounts. Use a separate random token in `secrets/webhook.token`.
3. Configure [Alertmanager](examples/alertmanager.yml) with the webhook token.
   Keep `toJson` so text starting with `[...]` stays a string.

```sh
cargo build --release --locked
./target/release/wechat-alertmanager --check
./target/release/wechat-alertmanager
```

`POST /webhook` uses the default route. `POST /webhook/ops` uses `[routes.ops]`.
Identical text on the same route shares an idempotency key within each fixed
`dedup_secs` window.

## Container

Mount the config and `secrets/` under `/etc/wechat-alertmanager/`, readable by
UID 65532. Set `listen` to `[::]:9095` for IPv6 or `0.0.0.0:9095` for IPv4.
A tag such as `0.1.1` publishes `ghcr.io/adamanteye/wechat-alertmanager:0.1.1`
and `latest`.
