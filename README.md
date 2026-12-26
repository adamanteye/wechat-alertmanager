# wechat-alertmanager

无状态 Rust HTTP relay。接收 [Alertmanager 标准 v4 webhook](https://prometheus.io/docs/alerting/latest/configuration/#webhook_config)，把一组告警或恢复通知转成一条中文消息，交给**已运行且已登录**的 [agent-wechat](https://thisnick.github.io/agent-wechat/zh-cn/api/overview/) 发送。

```text
Alertmanager ── POST /webhook ──▶ relay ── POST /v1/accounts/{id}/sends ──▶ agent-wechat
             ◀── HTTP 状态码 ────       ── GET  /v1/accounts/{id}/sends/{send_id}（如需确认）
```

relay 不管理微信登录，不启动 Hub，不写本地文件，不维护队列。每个 webhook 最多提交一次。只有微信服务端确认 `accepted` 才向 Alertmanager 返回成功。失败直接返回 HTTP 错误，是否重试由 Alertmanager 决定。

## 配置和启动

1. 从已有 Hub 获取账号 ID、聊天 ID 和只授权该账号 `send` 的 [API 令牌](https://thisnick.github.io/agent-wechat/zh-cn/api/tokens/)。将纯令牌写入 `secrets/agent.token`。relay 本身不需要安装 `wx`，也不需要读取聊天记录。
2. 为 Alertmanager 调用 relay 单独准备一份 Bearer 令牌。以下示例在首次配置时生成它。不要把令牌放进 Git。

```sh
umask 077
mkdir -p secrets
openssl rand -hex 32 > secrets/webhook.token
cp examples/relay.toml wechat-alertmanager.toml
```

3. 编辑 [relay 配置](examples/relay.toml)，将 `agent_url` 改为已有服务的地址，填写 `account_id` 和 `thread_id`。地址不带 `/v1`。可先使用文件传输助手 `filehelper`，发群消息时使用群 ID。若使用集群私有 CA，设置 `agent_ca_file` 指向 PEM 根证书文件。该信任配置只作用于对应路由，证书需匹配服务域名。上游的明文 HTTP 仅限本机回环地址，跨 Pod 请使用 [Hub 的 HTTPS 监听](https://thisnick.github.io/agent-wechat/zh-cn/start/remote/)。
4. 使用 Rust 1.93 或更高版本编译，或直接运行已有的 release 二进制。

```sh
cargo build --locked --release
./target/release/wechat-alertmanager --config wechat-alertmanager.toml --check
./target/release/wechat-alertmanager --config wechat-alertmanager.toml
```

所有相对路径均以配置文件所在目录为基准。`--check` 只验证配置和本地文件，不访问上游。配置和密钥在启动时读取，轮换后重启进程。

## 接入 Alertmanager

将 [examples/alertmanager.yml](examples/alertmanager.yml) 中的 receiver 合并到现有配置，并在路由树中引用。以下为同机示例，`credentials_file` 需指向 Alertmanager 可读取的 webhook 令牌副本。不要把 `agent.token` 传给 Alertmanager。

```yaml
receivers:
  - name: wechat
    webhook_configs:
      - url: http://127.0.0.1:9095/webhook
        send_resolved: true
        timeout: 15s
        max_alerts: 50
        http_config:
          authorization:
            type: Bearer
            credentials_file: secrets/webhook.token
```

使用默认 v4 JSON 即可。让 webhook 超时大于 relay 的 `timeout_secs`，并预留网络和读取请求体的时间。`group_interval` 应大于 webhook 超时。可用 `amtool check-config examples/alertmanager.yml` 验证示例。

每个 `[routes.NAME]` 对应 `POST /webhook/NAME`，其中 `default` 还可以用 `POST /webhook`。各路由独立设置上游地址、账号、聊天和令牌。目标只从配置读取，入站通知不能改收件人。

## 投递结果

| HTTP | 含义 |
| --- | --- |
| 200 | 微信服务端已接受，不能证明收件人已读 |
| 400 / 401 / 404 / 408 / 413 | 请求格式、凭据、路由、读取超时或大小问题 |
| 409 | 上游返回 `needs_review`，结果未知。请根据日志中的发送 ID 在 Hub 或手机上核查 |
| 502 | 连接失败、上游 HTTP 错误、回执异常、发送失败或取消 |
| 504 | 本次提交和确认超过 `timeout_secs`，上游仍可能完成发送 |

- 上游的 `202` 仅代表受理。`queued` 或 `submitting` 时，relay 在同一个 HTTP 请求内查询该发送 ID。出现错误就结束请求，后台不会继续补发。Alertmanager 的 [webhook 实现](https://github.com/prometheus/alertmanager/blob/v0.35.1/notify/webhook/webhook.go) 将 5xx 作为可重试失败，4xx 也记为失败，但不会在本轮自动重试。
- 幂等由 [agent-wechat](https://thisnick.github.io/agent-wechat/zh-cn/how-it-works/sends/) 处理。relay 按目标、规范化通知和固定时间窗口生成 `Idempotency-Key`。默认每 120 秒切换窗口。同一窗口内重试可以命中原回执，包括失败回执。跨窗口重试可能重复发送，不保证恰好一次。建议 `dedup_secs` 小于 `repeat_interval`，并保持各副本时钟同步。
- 请求体上限为 1 MiB。每组先展示仍然触发的告警。文本上限为 3800 字节，超长字段截短，未展示条数和 Alertmanager 的 `truncatedAlerts` 分别列出。

## 容器镜像

使用不带 `v` 前缀的版本号。推送 Git tag `0.1.0` 后，测试通过即发布 `ghcr.io/<owner>/wechat-alertmanager:0.1.0` 和 `latest`（amd64、arm64）。镜像只包含 musl 静态程序，以 UID/GID 65532 运行。将配置和密钥只读挂载到 `/etc/wechat-alertmanager/`，默认配置文件名为 `wechat-alertmanager.toml`。

## Kubernetes

可将 relay 单独部署为 Deployment，使用只读根文件系统。配置和令牌分别挂载 ConfigMap、Secret，无需 PVC、可写临时目录或微信客户端容器。设置 `listen = "0.0.0.0:9095"`，将 Alertmanager 的 URL 指向 relay 的内部 Service，通过受控网络或 TLS 代理保护入站请求。`GET /healthz` 只表示进程存活。微信会话和数据由已有 Hub 维护，关键告警请保留独立备用通道。

从旧版迁移时删除配置中的 `state_file`，为每个路由显式填写 `agent_url`。旧的本地去重记录不会读取或迁移。

## 测试

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

真实 Alertmanager 故障测试会让上游首次返回 503，检查 Alertmanager 的 webhook 失败计数和后续重试。成功链路测试额外需要 [agent-wechat 的 wx-dev](https://github.com/thisnick/agent-wechat/tree/3bd170a4db847af260c5654e5d807e65088ecea5/packages/native-client-rust/crates/wechat-simulator)，验证模拟微信收到告警和恢复消息。两个测试均使用隔离的测试数据，无需真实账号。

```sh
cargo test --locked --test e2e alertmanager_records_failed_request_and_retries -- --ignored --nocapture
cargo test --locked --test e2e -- --ignored --nocapture
```

手工测试可使用 [示例告警](examples/firing.json)。以下第二条命令会实际向所配置的聊天发送消息。

```sh
curl -fsS http://127.0.0.1:9095/healthz
curl -fsS http://127.0.0.1:9095/webhook \
  -H "Authorization: Bearer $(cat secrets/webhook.token)" \
  -H 'Content-Type: application/json' --data-binary @examples/firing.json
```
