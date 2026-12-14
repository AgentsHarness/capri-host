# Capri 会话与运行时协议

Capri 用一套会话接口连接浏览器、Host 和多种 Agent。客户端以 `hostId` 选择设备，以 `sessionId` 定位会话，以 `runtimeId` 和 `capabilities` 决定可以执行的操作。Host 在进程内加载驱动，Hub 负责配对、授权、中继和事件投递。Host 与 Hub 继续使用 wire v3。

## 实现入口

| 使用者 | 契约 | 实现或示例 |
| --- | --- | --- |
| 驱动作者 | [Driver、Peer、Sink 和能力接口](../internal/protocol/runtime.go) · [驱动事件](../internal/protocol/event.go) | [最小驱动与 HTTP 测试](../internal/server/runtime_protocol_test.go) · [Pi](../internal/adapters/pi/pi.go) · [RPC](../internal/adapters/rpc/pool.go) |
| Host 作者 | [Sessions](../internal/protocol/sessions.go) · [HTTP 服务需要的接口](../internal/server/bridge_api.go) | [Manager](../internal/runtime/manager.go) · [注册入口](../cmd/capri-host/main.go) |
| 客户端作者 | `github.com/AgentsHarness/capri-hub/wire/session` | [HTTP 路由](../internal/server/routes.go) · [SSE](../internal/server/http.go) |
| 中继实现者 | `wire/PROTOCOL-V2.md` 的 v3 帧与 `wire/events/events.json` 的事件属性 | [Host 中继](../internal/hub/PROTOCOL.md) · [事件总线](../internal/eventbus/bus.go) |

`wire/session` 中的 `requests.go`、`host.go`、`runtime.go`、`history.go`、`session.go` 和 `usage.go` 定义路径、JSON 字段、可选性和单位。新增字段保持向后兼容。客户端应容忍未知字段、事件和能力键。驱动 SPI 当前位于 Go 的 `internal` 目录中，接入方式是随 Host 编译。

## 从一个最小会话开始

1. 直连时订阅 `GET /events`，首帧 `hello` 提供设备状态和运行时目录。经 Hub 时，浏览器连接 `/ws/fe`，选择设备并发送 `{"v":1,"type":"subscribe","host":"device"}`，再读取 `/api/status?host=device`。切换会话时发送 `{"v":1,"type":"viewing","host":"device","session":"S"}`。中继的 HTTP 路径沿用下表，附加 `host` 查询参数。
2. 从 `GET /api/runtimes` 选择 `available` 为真的运行时。创建请求示例为 `POST /api/session`，正文 `{"runtimeId":"pi","cwd":"/work/repo"}`。保存响应中的 `sessionId`。下文以 `S` 代指这个值。
3. 发送 `POST /api/prompt`，正文 `{"sessionId":"S","blocks":[{"type":"text","text":"你好"}],"meta":{"promptId":"p1"}}`。HTTP 200 和 `ok:true` 表示 Host 已受理。通过事件流接收输出、审批和最终结果。浏览器断开后回合继续运行。
4. 重连时读取 `status`，用 `roster` 和 `pendingRequests` 恢复当前会话的状态。调用 `session-resume` 或 `session-load`，再用 `session-updates` 获取历史。历史读取可与恢复并行。

会话 ID 对客户端和 Hub 都是不透明字符串。选中的新会话默认运行时只影响创建。已有会话始终使用原驱动，原生 ID 可以在不同驱动中重复。遇到旧响应缺少 `runtimeId` 时，现有客户端仍兼容历史 ID 格式。

## HTTP 契约

请求和响应使用 JSON。客户端使用当前连接的身份凭据。`GET /api/status` 返回 `Status`，`GET /api/runtimes` 返回 `runtimes` 和 `defaultRuntimeId`。下表列出核心 POST 接口，路径均以 `/api/` 开头。成功响应含 `ok:true`。带 `result` 的旧扩展可能再包一层 `result`，客户端应按端点解析。

| 路径 | 主要请求字段 | 成功响应 |
| --- | --- | --- |
| `session` | `cwd`、可选 `runtimeId`、`runtimeModel`、`runtimeEffort` | `sessionId`、已知的 `runtimeId` 和 `cwd` |
| `sessions` | 可选 `cwd`、`cursor`、`meta` | `sessions`、可选 `nextCursor` 和 `meta`。Host 索引行在首页合并 |
| `session-summaries/workspace-list` | `{}` | `result.all_sessions`，按目录分组 |
| `session-summaries/workspace-list-recent` | `limit` | `result` 为按最近活动时间倒序的摘要数组 |
| `session-load`、`session-resume` | `sessionId`、`cwd`、可选 `meta` | 前者在顶层返回状态，后者用 `result`。两者可带 `busy`、`runtimeId`、模型和模式 |
| `session-state` | `sessionId` | `session`，含 `busy`、`awaitingInput` 和派生状态 |
| `session-rename` | `sessionId`、`title` | `result` |
| `session-close`、`session-delete` | `sessionId` | `result`。关闭释放连接，删除移除会话索引。Host 导入的原生文件由所属工具管理 |
| `prompt` | `sessionId`、非空 `blocks`、可选 `messageId`、`meta` | 受理确认。文本块为 `type/text`，图片块为 `type/data/mimeType`，`data` 为 Base64 |
| `cancel` | `sessionId` | 取消请求已提交。以回合终态为准 |
| `session/commands` | `sessionId` | `result` 为当前运行时命令数组（`name`、`description`、`source`） |
| `session/branch` | `sessionId`、`action`，`fork` 另带 `entryId` | `list` 返回 `result.messages`，`tree` 返回 `result.tree` 扁平预览和 `leafId`，`fork`、`clone` 返回新 `result.sessionId`，`fork` 另带 `text` |
| `session/compact` | `sessionId`、可选 `customInstructions` | `result` 为压缩结果；压缩期间和结束后通过 `auto_compact_*` 通知客户端 |
| `workspace/search` | `cwd`、可选 `sessionId`、`query`、可选 `limit` | `result.matches` 为工作区相对路径及匹配位置 |
| `workspace/git/status`、`workspace/git/diff` | `cwd`、可选 `sessionId`，diff 带 `path` 和 `staged` | 当前目录只读 Git 状态和单文件补丁 |
| `queue/status` | `sessionId` | `queue`，没有队列快照时为 `null` |
| `client-response` | `requestId`、`result` 或 `error` | 请求已处理 |
| `runtime-models` | `runtimeId`、可选 `sessionId` | `models`，包含 `currentModelId`、`reasoningEffort`、`availableModels` |
| `set-model` | `sessionId`、`modelId`、可选 `reasoningEffort`、`contextWindow` | 可选 `warning`，表示部分设置未生效 |
| `session-updates` | `sessionId`、`cwd`、分页参数 | `totalCount`、`hasMore`、`updates`、可选轮次目录和投影信息 |
| `session-info` | `sessionId` | `session`，含工作目录、Host、状态和模型 |
| `session/info` | `sessionId` | `result`，含当前模型、API、轮数和窗口 |
| `session/usage` | `sessionId` | `result`，含累计消耗、调用、费用和可选模型分项 |
| `session-stats` | `sessionId`、`cwd` | `stats`，含轮数、工具步数、时长、吞吐、命中率和窗口 |
| `git-info` | `cwd`、可选 `sessionId` | `branch`、`isWorktree`、`mainRepo` |
| `usage-report` | 可选 `cwd`、`sessionId`、`from`、`to`。指定会话时同时传 `cwd` | `result`，含会话数、总计、模型分项和数据覆盖区间 |

通用 Host 要求发送和取消时明确指定会话。只有原生后端可用时保留旧版活动会话回退。一个 Host 可注册多个普通驱动和至多一个接管旧 ID 的原生后端。首选运行时可用时优先选择，否则按注册顺序选择首个可用项。目录展示顺序按 ID 排序。

`commands`、`shell`、`modelPreference`、`compact`、`clone`、`fork`、`branchTree`、`fileSearch`、`gitDiff`、`queueEdit`、`queueClear` 分别控制上述入口。`shell` 仅接受单一文本块，块的 `_meta.bash_command` 与 `text` 必须一致。

托管队列使用 `queue_changed` 和 `queue/status` 的 `hostQueue: true`，条目带 `behavior`、`version` 和 `imageCount`。沿用 `queue/edit`、`queue/remove`、`queue/reorder`、`queue/interject`、`queue/clear`，传入显式 `sessionId`。托管的 `followUp` 可编辑，已交付给原生队列的 `steer` 固定在前部。新回合先广播带 `runningPromptId` 的快照，再广播 `busy` 和输入回显。

### 手动压缩

`hello`、`GET /api/status` 和 `GET /api/runtimes` 的运行时条目带 `capabilityVersion: 1`。从版本 1 起，`capabilities.compact` 显式声明标准压缩能力。客户端仅在目标运行时可用且声明为 `true` 时展示动作。显式 `false` 在所有版本均生效。仅对已完成握手、缺少版本和 `compact` 声明的旧 Grok 使用 `POST /api/compact {sessionId, note?}`。该兼容入口允许省略会话 ID，沿用原生活动会话。

标准请求示例

```http
POST /api/session/compact
Content-Type: application/json
Idempotency-Key: compact-8a73d43b

{"sessionId":"…","customInstructions":"保留未完成的任务"}
```

Host 按会话归属执行。受理后发布 `auto_compact_started`，名册和加载响应带 `busy: true`、`compacting: true`。压缩独立于提问回合，可用 `POST /api/cancel` 指定同一 `sessionId` 请求取消。终态为 `auto_compact_completed`、`auto_compact_failed`、`auto_compact_cancelled` 之一。手动事件统一带 `update.reason: "manual"`。成功时在终态前发布一次 `usage`，未知的占用量为 `null`。客户端收到实时完成事件后刷新会话统计，历史回放只恢复展示。

HTTP 同步等待执行结果，成功返回 `{"ok":true,"result":{…}}`。HTTP 和事件流的到达顺序可变。缺少会话 ID 或请求体无效返回 400，未知会话返回 404，忙碌、并发压缩或已取消返回 409，缺少能力返回 422。沿用 Capri 的上游错误约定，原生 JSON-RPC 拒绝可返回 200 和 `ok:false`，上游传输失败返回 502。访客无写权限。客户端断开后 Host 继续处理已提交的操作。重试沿用相同 URI、请求体和幂等键，所有者在直连和 Hub 中继间切换时共享幂等结果。

### Grok 扩展接口迁移

- FE v0.4.0 及更早版本的 `!` 命令依赖已退役的独立终端接口。使用此功能时请升级到 v0.4.1 或更高版本。自建客户端通过 `POST /api/prompt` 发送带 `_meta.bash_command` 的文本块，运行中的命令仍可调用 `POST /api/terminal/background` 转入后台。
- Grok 模型列表、会话配置和子代理消息分别使用 `POST /api/models/list`、`POST /api/session/config-option` 和 `POST /api/subagent/message`。旧版路径别名已移除。
- 历史回放使用 `POST /api/session-updates`。已安装插件从 `GET /api/extensions` 的 `plugins` 读取。插件安装、Grok 登录、密钥与订阅管理交给运行时原生工具。

### 错误和重试

Host 将 `ErrInvalid` 映射为 400，`ErrNotFound` 为 404，`ErrBusy` 和 `ErrConflict` 为 409，`ErrUnsupported` 为 422。`writeAgentError` 将上游传输失败映射为 502。旧 JSON-RPC 拒绝仍可返回 200 和 `ok:false`，因此调用方同时检查状态码与 `ok`。受理后的执行错误通过 `error` 事件传递。

创建、发送和应答各用独立的 `Idempotency-Key`。同一次操作的网络重试复用键、URI 和原始请求体。Host 按设备和调用身份划分幂等记录。相同键配不同请求会得到 409，结果未知时先核对会话状态和历史。回合另外使用 `meta.promptId` 去重，缺省可用 `messageId`。进程内回合去重与可持久化的 HTTP 幂等记录具有不同的有效期。

Host 每 5 分钟和正常退出时将这段时间的 API 执行次数写入本地日志。`[api-count]` 按 Host 版本、路由模板和 HTTP 状态码分组，`direct` 与 `relay` 分别记录直连和中继次数。未匹配的 API 请求归入 `unmatched`。鉴权拦截、幂等回放和并发等待均在计数之前处理。

### 实时事件和交互

直连 SSE 和 Hub 的同一事件使用相同 `seq`。客户端按设备和当前连接纪元处理序号，按 `sessionId` 过滤会话内容。`seq` 用于投递，历史的 `msgSeq` 用于会话内定位。`trimmed` 表示正文需要从历史重建。队列、终态和请求的投递策略由 `wire/events/events.json` 统一定义。

| 驱动产生的信号 | Host 动作 |
| --- | --- |
| `Text`、`Thought` | 推送 `chunk`、`thought`，合并同类连续文本后持久化 |
| `ToolCall`、`ToolUpdate` | 用相同 `toolCallId` 更新工具，保存输入、输出、内容和扩展字段 |
| `Usage` | 独立处理 `Context` 窗口快照和 `UsageDelta` 单次消耗 |
| `Model` | 更新模型、API 和窗口容量 |
| `Dequeue` | 运行时已接手下一条输入。引导消息以 `session_interjection` 在当前回合显示，保留原 `promptId`。普通队列消息先结束上一回合，再切换到新 `promptId` 并广播队列 |
| `Done`、`Cancelled`、`Failed` | 结束当前回合，写入 `turn_completed`，广播 `done` 和 `stopReason`。失败时还会发送 `error` |
| `Sink.Ask` | 生成 `requestId`，保存待答状态，推送 `client_request`，完成时推送 `client_request_resolved` |

`Sink.Ask` 使用 `permission`、`question`、`input` 三种交互。浏览器兼容层沿用 `x.ai/ask_user_question` 卡片，在 `params` 中给出 `interactionKind`、`allowInput`、`deadlineAt`、`questions`。`receivedAt` 和 `deadlineAt` 是 Unix 毫秒。未指定超时使用 15 分钟，最长 24 小时。多标签页应答和超时竞争同一个请求，只有第一个有效应答能调用原连接的回调。

选择操作时发送 `{"requestId":"R","result":{"outcome":"accepted","optionId":"once"}}`。旧客户端可用 `answers` 按问题标题传选项文案数组，重名选项需要 ID。允许输入时可通过 `annotations[标题].notes` 传文本。取消或超时传递 `Cancelled:true`。原生 Grok 的权限请求仍使用 `permission-response`，支持其特有的作用域和跟进消息。

### 历史与统计

`turnIndex=N` 获取末尾 N 个用户回合，优先于 `offset/limit`。负 `offset` 从末尾计算。`promptStarts` 和 `promptPreviews` 按轮次对应，归一化历史按 `msgSeq` 排序。`detail=meta` 省略 `updates`。`lite` 生效时返回 `projected` 和 `omittedBytes`，缺少标记时按完整历史处理。原生后端可额外支持 `stream`、`chunkSize` 和侧问记录。

实现 `NativeHistory` 的驱动负责保存对话。Pi 回放、统计和分支直接读取原生 JSONL。回合开始时 Host 记录原生文件长度，重连时读取该位置之前的历史，再拼接内存里的当前回合。回合结束后以 Pi 已保存的内容为准。`HistorySource.Limit` 只约束单次读取，零值表示读取完整文件。读取已回收会话的历史或统计无需启动 Agent。

`CAPRI_HOME/sessions` 保存会话索引和隐藏标记。Pi 的首条提问预览仅用于内存展示，已落盘会话的标题从原生文件恢复。旧版 Pi 索引里的 `nativeBytes` 和本地 JSONL 增量在回放时忽略。缺少原生历史接口的托管驱动继续使用 Host 的 JSONL 记录。

窗口 `used:null` 表示占用未知，`used:0` 表示已知为空。输入包含缓存读写，输出包含推理 token。费用单位为 10⁻¹⁰ 美元，缺失表示未知。报表时间窗为闭区间，接受 Unix 秒或毫秒，输出秒。Host 对同一份消耗只采用一个来源，实时累计覆盖历史总量。原生账本去重由生产方完成，各来源合并后按总缓存读取量除以总输入量计算命中率。

## 接入一个驱动

实现 `Driver.Info` 和 `Driver.Open`，在 `cmd/capri-host/main.go` 的 `runtime.New` 调用中注册。`Info` 返回稳定唯一的 ID、名称、可用性和能力表。Host 补充 `sessionInfo` 和 `sessionStats`。`images`、`permissions`、`interactiveQuestions`、`steer`、`followUp`、`modelSwitch`、`reasoningEffort`、`modelPreview`、`contextUsage`、`sessionUsage` 按实际能力声明。

`Open` 读取 `OpenOptions`，返回 `Peer` 和 `OpenResult`。创建成功后回传原生 ID，恢复时校验身份并遵守 `RequireFile`。若无法恢复所需文件，返回错误。Host 负责持久化并保留既有统计字段。`Peer` 实现 `Start`、`Cancel`、`Close` 和 `Done`。`Start` 的上下文限制受理时间，长回合在受理后独立运行。每次打开获得独立的 `Sink`，能识别归属时在事件里带上 Capri 的 `TurnID`。Host 丢弃已退出连接和旧回合的迟到事件。

| 可选实现 | 所属对象 | 用途 |
| --- | --- | --- |
| `ModelPreviewer` | Driver | 不打开目标会话即可查询模型目录 |
| `Models` | Peer | 查询和选择该会话的模型、思考强度 |
| `NativeHistory` | Driver | 发现原生会话并按需将原生历史转换为会话事件 |
| `NativeMetadata` | Driver | 从已知原生文件恢复会话标题和更新时间 |
| `NativeStats` | Driver | 按原生来源与时间窗聚合 |
| `LiveStats` | Peer | 用在线累计快照刷新统计 |

Grok 由 `internal/adapters/grok` 注册，同时实现 `runtime.NativeBackend`。它保留原生旧 ID、进程生命周期、队列、审批、账本和终态发布权，并直接写入同一事件总线。Host 仅合并目录与统计。`server.GrokAPI` 单独接收私有扩展。未加载扩展或目标属于其他驱动时，对应写操作返回 422。

## 验证入口

`internal/server/runtime_protocol_test.go` 使用只实现六个必需方法的驱动验证创建、发送、审批、工作区、历史和统计，并用模拟 Grok 验证混合路由。`internal/adapters/rpc/pool_test.go` 使用子进程验证 Codex 和 DSH 的原生协议恢复。`internal/runtime/manager_test.go` 覆盖旧索引、并发创建、回合归属、重连、审批超时和队列。

在 Host、Hub、Hub 的 `wire` 子模块中分别运行 `go test ./...`。在 Host 仓库执行 `CAPRI_E2E_HUB=/path/to/acp-hub go test -tags e2e ./internal/hub -run TestE2EHubBinary -count=1` 可验证真实 Hub 二进制与 Host 客户端之间的 QUIC 和 WebSocket 中继。
