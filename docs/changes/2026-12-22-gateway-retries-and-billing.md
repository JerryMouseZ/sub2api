# 网关 429 重试、计费诊断和大请求处理

适用于从 v2.30.5 派生的开发分支。该改动不需要数据库迁移。

## 设置 429 重试上限

管理员在「系统设置 → 网关 → 429 重试与账号回避」中设置次数。首次发送不计入重试。同一入站请求的上游重试与换账号尝试共享上限，原有请求截止时间、账号策略和禁止重放条件仍然有效。

| 重试次数 | 处理方式 |
|---|---|
| 0（默认） | 上游首次返回 HTTP 429 即结束当前请求，保留 429 状态。 |
| 1–10 | 允许符合条件的请求在 429 后最多额外尝试指定次数。若上游要求的等待超过本地等待上限或请求剩余时限，提前结束。 |

已发出 HTTP 响应头的流无法更改状态码。SSE 和 WebSocket 使用各自的终止或错误机制，已经输出的内容不会重发。客户端 SDK 可能独立重试。账号默认回避时间只影响后续请求的调度。

沿用 `GET /api/v1/admin/settings/rate-limit-429-cooldown` 与同路径的 `PUT`。例如只调整重试次数时发送以下 JSON，既有冷却配置会保留。

```json
{"retry_count": 0}
```

未设置或旧配置缺少此字段时为 0。旧管理端更新冷却时间时，省略本字段可保留已有次数。保存成功会刷新本实例的重试设置缓存，其余新版本实例的缓存有效期为 5 秒。旧版网关进程不识别该字段。管理员设置页和网关页签使用同一提示 ID `gateway-429-retry-count-v1`。

## 排查计费问题

开启运维监控后，管理员可读取 `GET /api/v1/admin/ops/runtime/billing`。结果属于当前进程，从 `since` 开始累计，重启后重置。比较两个采样点时须确认两次来自同一实例且 `since` 一致。

- `failures_by_stage` 按处理阶段计数，独立于日志采样。失败次数不能直接换算成未扣费笔数。
- `outcome_unknown` 统计提交结果无法确认的事件，`receipt_confirmed` 统计提交回执报错、但已查到匹配账本记录的事件。两者是阶段计数的细分，不能重复相加。
- `billing_sql` 和 `routing_sql` 覆盖直接结算事务与受限选路快照。各自记录成功开始数、进入失败数、等待总纳秒和事务路径耗时总纳秒。等待包含并发许可与开始事务的耗时。
- 网关用量错误日志增加 `request_id`、`billing_ref`、`billing_stage`、`billing_failure` 和 `billing_outcome`。计费引用是请求键的短摘要，不能代替数据库去重键。

直接结算在提交回执丢失时进行一次有时限的只读检查。核对去重键、请求指纹、用量归属，以及必要的计价凭据。没有足够证据时保留结果未知状态。该检查不执行补扣或重复缓存变更。

## 性能变更与检查

- 复用可重放 JSON 字节。仅在能够排除时区字段时跳过遍历。保留转义字段、调试日志与出口变化的完整处理路径。
- 分段写入兼容缓存键，规范化失败时从头回退。普通文本在内容等价时直接参与协议转换，保留不同租户的既有隔离逻辑。
- 在同一个只读快照内批量查询网关的分组、模型限制、代理与暂停状态。发送前仍做独立复核。借用连接前限制并发快照数，给计费等其他工作留出容量。
- 上游 gzip 逐段读取重放正文，复用重置后的编码器。沿用允许的主机、签名排除、并发限制和节省比例门槛。压缩日志包含原始字节数、发送字节数及编码耗时。

可在 `backend` 目录用合成数据复核关键路径。

```sh
go test -tags=unit ./internal/service ./internal/repository ./internal/handler ./internal/handler/admin ./internal/server/routes ./internal/pkg/apicompat -run 'Test(Gateway429|Admin429|GatewayVideoReadFailoverBoundary|GatewayRequest|GatewayRoute|BillingFailure|BillingCommit|VerifyUsageReceipt|Timezone|CanonicalChatText|CompatSeed|SamplingFastPath|UpstreamGzip|GzipUpstream)'
go test -tags=unit ./internal/service ./internal/repository -run '^$' -bench 'Benchmark(TimezoneWire|ChatHotPath|UpstreamGzipWire)' -benchmem
```

部署评估应在相近请求大小、模型分布和成功吞吐下对比 CPU 秒、首个令牌延迟、429/503、数据库连接等待与计费告警。微基准只能反映被测步骤。
