# 网关 429 重试、计费诊断和大请求处理

本分支已合入 2.31.0，新增第 441 号余额预测索引迁移和第 442 号普通钱包计费队列迁移。旧版本升级仍需执行 2.31.0 自带的迁移。

## 设置 429 重试上限

管理员在「系统设置 → 网关 → 429 重试与账号回避」中设置次数。首次发送不计入重试。同一入站请求的上游重试与换账号尝试共享上限，原有请求截止时间、账号策略和禁止重放条件仍然有效。

| 重试次数 | 处理方式 |
|---|---|
| 0（默认） | 上游首次返回 HTTP 429 即结束当前请求，保留 429 状态。 |
| 1–10 | 允许符合条件的请求在 429 后最多额外尝试指定次数。若上游要求的等待超过本地等待上限或请求剩余时限，提前结束。 |

决定可重试后，取上游要求与本地退避中较长的一项，只等待一次。若没有剩余的重试或切换机会，直接返回。例子中上游要求等待 1 秒，本地也要求 1 秒，总等待为 1 秒。客户端自行排队时建议保留 0。

已发出 HTTP 响应头的流无法更改状态码。SSE 和 WebSocket 使用各自的终止或错误机制，已经输出的内容不会重发。客户端 SDK 可能独立重试。账号默认回避时间只影响后续请求的调度。

沿用 `GET /api/v1/admin/settings/rate-limit-429-cooldown` 与同路径的 `PUT`。例如只调整重试次数时发送以下 JSON，既有冷却配置会保留。

```json
{"retry_count": 0}
```

未设置或旧配置缺少此字段时为 0。旧管理端更新冷却时间时，省略本字段可保留已有次数。保存成功会刷新本实例的重试设置缓存，其余新版本实例的缓存有效期为 5 秒。旧版网关进程不识别该字段。管理员设置页和网关页签使用同一提示 ID `gateway-429-retry-count-v1`。

## 429 重试边界与恢复任务

本次在含 PostgreSQL 主计费的分支上移植 [PR #1](https://github.com/loufilk/sub2api/pull/1) 的部分改动。默认重试次数、全局切换上限和计费模式不变。

- 同账号重试遵循响应头和响应体提供的等待提示。等待超出请求或账号时限时，不提前重放。只有明确标为账号范围的错误，才会在切换决策里解除旧账号的等待约束。提供方、请求级和未知范围保留等待提示。切换次数已耗尽或策略禁止切换时，不预扣一次重试。
- Antigravity 在策略判定时先计算等待，决定实际发起重试时才计数。上游明确返回的 429 保留原状态和等待信息。只有本地容量判断等未得到上游 429 的失败继续使用对应状态码。
- WebSocket 在收到下一轮客户请求时刷新 429 预算，同一轮内重试或重建上下文不刷新。连接级切换和其他安全限制继续有效。Live 建连用尽重试次数时明确返回 429。
- 每轮调度可缓存成功读取与明确不存在的父账号。数据库临时超时不会被缓存成账号不存在。
- SQLite 仍沿用不可变计费快照、有界入队和按行 ID 批量确认。故障恢复每页 32 条，一次最多 4 页，共用原 5 秒周期预算。遇到不足一页、未领取到任何事件、确认失败、取消或超时停止本轮。每轮最多尝试 128 条，实际速度取决于主库及缓存处理耗时。

## 普通钱包计费持久化

个人余额的有价 token 请求在生成报价和去重键后先写 PostgreSQL。SQLite 默认为故障兜底。已有资金租约、团队、订阅、代理计价、图片和视频的专用结算路径保持不变。

```yaml
billing:
  usage_journal_connections: 32
  usage_outbox_enabled: true
  usage_outbox_directory: ""
```

- 第 442 号迁移创建有 WAL 保护的短期队列表 `billing_wallet_journal`。启动时验证队列可用，支持 `migration_mode: validate` 的部署需先单独执行迁移。老版 `usage_billing_events` 的消费者有独立的租约与余额语义，继续处理原有工作。没有历史数据回填。
- 默认在每个进程中额外开一个上限为 32 的 PostgreSQL 连接池，供新队列与普通钱包直接结算使用。配置 `usage_journal_connections: 0` 改为共享现有池。评估主库总连接预算时计入滚动升级期间两个进程的并存。合并开关及用户范围沿用现有动态设置。
- PostgreSQL 队列每批最多 128 个写入或确认操作，首条等待最多约 5 毫秒收集同批请求。提交使用 `SET LOCAL synchronous_commit = on`。调用方取得持久化回执后发起结算，正常路径不向 SQLite 暂存或确认。余额合并仍通过原有的 `billing_balance_settlements` 和 `billing_balance_pending` 执行，每 250 毫秒最多处理 512 条，满批时继续处理。无需等待凑满。
- 开启余额合并的个人钱包按用户收集已持久化的请求，等待约 1 毫秒或收到 64 笔就提交。32 个独立连接允许最多 8 个并行结算事务。新请求的去重、待扣、配额、原始报价、规范金额、用量明细和 128 个分片的待扣汇总同事务提交。每条用量按请求 ID 和 API Key ID 找回自己的回执。
- 单笔、团队、订阅、分站及其他未命中合并条件的请求保留原有路径。遇到重复键或单行数据错误时，先回滚再逐笔核对。提交结果未知时只核验回执，未核实的事件留在队列恢复。
- 只有首次持久化遇到存储错误或超时才会尝试 SQLite。相同请求正在处理或指纹冲突均不会改走备用队列。若主库已持久化，后续结算或确认失败由主库恢复。两端都不能暂存时仍尝试原 PostgreSQL 原子事务；若也失败，返回错误并告警。此时、报价前退出或首次写入尚未完成时发生故障，不能保证自动恢复。
- 快照保留原报价、量化金额、计费模型、用量、服务档位、请求与归属标识及原始观察时间。移除关联对象、客户端 IP、User-Agent 和会话字段，不保存请求正文。正常结算确认后清理对应行。若丢失提交回执，两端可能各有一份事件。通过同一请求号、API Key ID、指纹和数据库去重凭据防重扣。已确认结算的事件只恢复缓存失效操作，不重算价格、不重发上游请求。
- 主库恢复按到期时间用 `FOR UPDATE SKIP LOCKED` 领取，单次上限 128 个事件，最多 8 个并行恢复任务。领取事务在结算前释放。领取租约为 30 秒，首写后留约一分钟处理宽限期，失败后指数退避。超过尝试次数或 24 小时以及冲突、损坏事件进入人工核对。正常结算仍由用量工作池发起。
- `usage_outbox_enabled` 只控制 SQLite 兜底及旧本地队列的恢复。默认保留，正常运行仍会检查未完成事件。投产时沿用原来的本地持久卷。未指定目录时使用 `DATA_DIR/billing-outbox`、容器的 `/app/data/billing-outbox` 或当前工作目录下的 `data/billing-outbox`。每个数据库目标有独立文件。禁止将 SQLite 放在多机共享的网络文件系统上或复制到别的数据库环境。
- SQLite 保持 WAL 和 FULL 同步，按同样的 5 毫秒或 128 个操作合并事务。按行 ID 批量确认，延迟回执不能删除新事件。恢复任务按 32 条一页批量领取，每轮最多 128 条。主库可用时，这一恢复任务也会排空升级前遗留的 SQLite 事件。
- `GET /api/v1/admin/ops/runtime/billing` 通过 `postgres_journal` 和 `outbox` 分别展示主库队列和 SQLite 兜底。比较同一进程的 `write_operations` 与 `write_transactions` 增量，配合 `max_batch_size` 看实际合并程度。主库的 `fallbacks` 计数表示实际转入本地队列的次数，不能折算成漏扣笔数。待处理数包含正在结算的请求，并在后台定期重新校准。应监控存储错误、积压趋势和隔离事件。
- 回退或停用前，先停止向待退版本分配新请求，待已接收的请求、两端待处理事件和余额结算队列排空，并核对隔离记录。保留原数据库与本地卷。旧版本不消费第 442 号表，不能在仍有待恢复事件时直接停止所有新版本消费者。不要清空队列或按错误日志补扣。

## 排查计费问题

开启运维监控后，管理员可读取 `GET /api/v1/admin/ops/runtime/billing`。结果属于当前进程，从 `since` 开始累计，重启后重置。比较两个采样点时须确认两次来自同一实例且 `since` 一致。

- `failures_by_stage` 按处理阶段计数，独立于日志采样。失败次数不能直接换算成未扣费笔数。
- `outcome_unknown` 统计提交结果无法确认的事件，`receipt_confirmed` 统计提交回执报错、但已查到匹配账本记录的事件。两者是阶段计数的细分，不能重复相加。
- `billing_sql` 和 `routing_sql` 覆盖直接结算事务与受限选路快照。各自记录成功开始数、进入失败数、等待总纳秒和事务路径耗时总纳秒。等待包含并发许可与开始事务的耗时。
- 网关用量错误日志增加 `request_id`、`billing_ref`、`billing_stage`、`billing_failure` 和 `billing_outcome`。计费引用是请求键的短摘要，不能代替数据库去重键。

直接结算在提交回执丢失时进行一次有时限的只读检查。核对去重键、请求指纹、用量归属，以及必要的计价凭据。没有足够证据时保留结果未知状态。该检查不执行补扣或重复缓存变更。

## 选路、流式完成和索引

单账号选路、普通调度的主库读取、OpenAI 发送前校验各用一条 PostgreSQL 语句取得本次需要的数据。每次发送前仍重新读取，不跨请求缓存权限或账号状态。发送前校验只读绑定和模型限制，影子账号的父账号也必须在同一个可见范围内。多账号候选保留只读、可重复读事务，同一分组的价格策略只装配一次。数据库集成用例覆盖绑定撤销、账号删除、父账号不可见和并发修改。

`GET /api/v1/admin/ops/runtime/billing` 增加以下进程级字段。比较相同进程的增量，使用相同统计窗口，重启后从零开始。

| 字段 | 含义 |
|---|---|
| `routing_reads` | 单条选路 SQL。等待时间从申请并发许可到获准，持有时间包含连接池取连接和读取结果。调用方已经持有的事务不重复统计。 |
| `routing_sql` | 仍需多条语句的选路事务。等待时间包含开启事务的开销，不能与单语句等待时间直接混算。 |
| `chat_streams.done_written`、`without_done` | 两个 Chat Completions 入口的 SSE 请求结束时，应用写入器是否接受了一条带空行结束符的完整 `data: [DONE]` 帧。普通 JSON 和其他接口不计。 |
| `chat_streams.write_failed` | 遇到写入错误或短写的流数。一条流最多计一次。 |
| `chat_streams.canceled_with_done`、`canceled_without_done` | 处理函数返回时，请求上下文已取消或过期，按终止帧写入状态分开统计。 |

写入失败、上下文取消和终止帧统计会重叠。网关写入成功不保证客户读到内容。调试级别的 `gateway.chat_stream_finished` 记录沿用请求日志中的请求标识，增加写入、取消和 HTTP 状态字段。不会记录流内容。不要用这些计数自动补扣或重发请求。

### 迁移和恢复

- 程序下次执行迁移时，`441_balance_forecast_hot_notx.sql` 并发创建 `balance_forecast_notify_users`，再移除旧的 `balance_forecast_users`。新谓词保留活跃、未删除、启用通知三个条件，正余额条件留给读取方。迁移不修改用户、余额及用量数据。中断后重新执行时，迁移器会先清理同名无效新索引。
- 部署前后对比 `pg_stat_user_tables` 中 users 的 `n_tup_hot_upd` 增量与 `n_tup_upd` 增量之比，并观察结算延迟和余额预测查询耗时。其他索引和页面空间也会影响 HOT 比例。若要恢复旧计划，先按 `331_balance_forecast.sql` 中的原条件并发重建旧索引，确认有效后再并发移除新索引。不要修改已应用的迁移文件。
- [用量索引审查脚本](../../deploy/usage-log-indexes.sql)单独运行，不随服务启动执行。使用指向目标库的 psql 连接环境运行 `psql -X -f deploy/usage-log-indexes.sql`。默认只读。扫描计数为 0 不能证明完整月结、导出和回查周期内都没有使用，请先核对统计重置时间和查询计划。
- 只有 `model`、`subscription_id` 两个单列 B-tree 是候选。脚本要求原索引当前扫描数为 0 且有效，无约束、唯一性和部分谓词，另有匹配列顺序、排序规则和操作符类的完整复合索引。一次只处理一个。避免与其他 DDL 同时执行，不要使用事务包装。

| 选择 | 传给 psql 的参数 | 恢复参数 |
|---|---|---|
| `idx_usage_logs_model` | `-v action=retire_model` | `-v action=restore_model` |
| `idx_usage_logs_subscription_id` | `-v action=retire_subscription` | `-v action=restore_subscription` |

操作后复查 `pg_index.indisvalid` 和报表查询计划。若并发创建被中断，需先核对同名无效索引再恢复。脚本不处理跨月去重或日志保留天数，不触碰用量主键、请求去重键和计费归档表。

## 性能变更与检查

- 复用可重放 JSON 字节。仅在能够排除时区字段时跳过遍历。保留转义字段、调试日志与出口变化的完整处理路径。
- 分段写入兼容缓存键，规范化失败时从头回退。普通文本、多轮历史、常见转义和纯文本内容数组复用消息字节。包含工具调用、多模态、缓存控制、未知字段或不规范转义时，受影响的消息回到原转换器。保留不同租户的既有隔离逻辑。
- 在同一个只读快照内批量查询网关的分组、模型限制、代理与暂停状态。发送前仍做独立复核。借用连接前限制并发快照数，给计费等其他工作留出容量。
- 上游 gzip 逐段读取重放正文，复用重置后的编码器。沿用允许的主机、签名排除、并发限制和节省比例门槛。压缩日志包含原始字节数、发送字节数及编码耗时。

可在 `backend` 目录用合成数据复核关键路径。

```sh
go test -tags=unit ./internal/service ./internal/repository ./internal/handler ./internal/handler/admin ./internal/server/routes ./internal/pkg/apicompat -run 'Test(PostgresWallet|UsageOutbox|ChatWire|Gateway429|Admin429|GatewayVideoReadFailoverBoundary|GatewayRequest|GatewayRoute|BillingFailure|BillingCommit|VerifyUsageReceipt|Timezone|CanonicalChatText|CompatSeed|SamplingFastPath|UpstreamGzip|GzipUpstream)'
go test -tags=unit ./internal/service ./internal/repository -run '^$' -bench 'Benchmark(UsageOutbox|TimezoneWire|ChatHotPath|ChatHistoryShapes|UpstreamGzipWire)' -benchmem
```

部署评估应在相近请求大小、模型分布和成功吞吐下对比 CPU 秒、首个令牌延迟、429/503、数据库连接等待与计费告警。微基准只能反映被测步骤。


在隔离 PostgreSQL 和测试缓存上运行以下集成用例，确认迁移已完成，输出中没有意外跳过。不要把测试连接指向生产库。

```sh
go test -tags=integration ./internal/repository -run '^Test(WalletJournal|UsageOutbox|UsageBillingDelivery|UsageBillingAdmission|UsageBillingRecovery|StagedBillingBatch)'
```
