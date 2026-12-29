# Capri 会话与运行时协议

Capri 用一套会话接口连接浏览器、Host 和多种 Agent。客户端以 `hostId` 选择设备，以 `sessionId` 定位会话，以 `runtimeId` 和 `capabilities` 决定可以执行的操作。Host 在进程内加载驱动，Hub 负责配对、授权、中继和事件投递。Host 与 Hub 继续使用 wire v3。

## 实现入口

| 使用者 | 契约 | 实现或示例 |
| --- | --- | --- |
| 驱动作者 | [Driver、Peer、Sink 和能力接口](../internal/protocol/runtime.go) · [驱动事件](../internal/protocol/event.go) | [最小驱动与 HTTP 测试](../internal/server/runtime_protocol_test.go) · [Pi](../internal/adapters/pi/pi.go) · [RPC](../internal/adapters/rpc/pool.go) |
| Host 作者 | [Sessions](../internal/protocol/sessions.go) · [HTTP 服务需要的接口](../internal/server/bridge_api.go) | [Manager](../internal/runtime/manager.go) · [注册入口](../internal/adapters/builtin.go) |
| 客户端作者 | `github.com/AgentsHarness/capri-hub/wire/session` | [HTTP 路由](../internal/server/routes.go) · [SSE](../internal/server/http.go) |
| 中继实现者 | `wire/PROTOCOL-V2.md` 的 v3 帧与 `wire/events/events.json` 的事件属性 | [Host 中继](../internal/hub/PROTOCOL.md) · [事件总线](../internal/eventbus/bus.go) |

`acp-hub/wire/session` 定义会话路径、JSON 字段、能力版本与依赖。当前会话协议的 `capabilityVersion` 为 14，设备工作区和中继帧各自独立版本化。该目录的 `go run ./gen` 同步生成前端 `src/api/types/session.generated.ts`、`session.payloads.generated.ts`、`session.details.generated.ts`、`session.hub.generated.ts`、`session.catalogs.generated.ts`、`session.library.generated.ts`、`session.git.generated.ts`、`session.events.generated.ts`、`session.extensions.generated.ts` 和 `session.magpie.generated.ts`。第一份包含设备、会话、目录、扩展及工作区路径和能力依赖，其余几份根据 Go 的 JSON 标签、嵌入字段、`//capri:module` 与 `//capri:enum` 常量组生成请求、响应、详情、Hub 控制面、Git、核心事件载荷、扩展 DTO 及枚举。`go run ./gen -check` 核对生成文件。状态快照按显式结构生成。`wire/events/events.json` 定义 87 种实时事件的原生更新透传、Hub 关键投递、3 个规范回合终态（`done`、`cancelled`、`turn_completed`）及前端渲染策略（Host 内部/NOOP 通知不再广播，任务/监控/定时事件统一为 `{type, update}` 信封）。在 `wire/events` 运行 `go run ./gen -check` 核对 `events.generated.ts`。客户端应容忍未知响应字段、事件和能力键。驱动 SPI 位于 Go 的 `internal` 目录中，随 Host 编译。

## 从一个最小会话开始

1. 直连时订阅 `GET /events`，首帧 `hello` 提供设备状态和运行时目录。经 Hub 时，浏览器连接 `/ws/fe`，选择设备并发送 `{"v":1,"type":"subscribe","host":"device"}`，再读取 `/api/status?host=device`。切换会话时发送 `{"v":1,"type":"viewing","host":"device","session":"S"}`。中继的 HTTP 路径沿用下表，附加 `host` 查询参数。
2. 从 `GET /api/runtimes` 选择 `available` 为真的运行时。创建请求示例为 `POST /api/session`，正文 `{"runtimeId":"pi","cwd":"/work/repo"}`。保存响应中的 `sessionId`。下文以 `S` 代指这个值。
3. 发送 `POST /api/prompt`，正文 `{"sessionId":"S","blocks":[{"type":"text","text":"你好"}],"meta":{"promptId":"p1"}}`。HTTP 200 和 `ok:true` 表示 Host 已受理。通过事件流接收输出、审批和最终结果。浏览器断开后回合继续运行。
4. 重连时读取 `status`，用 `roster` 和 `pendingRequests` 恢复当前会话的状态。调用 `session-resume`，再用 `session-updates` 获取历史。历史读取可与恢复并行。

会话 ID 对客户端和 Hub 都是不透明字符串。选中的默认运行时只影响创建。已有会话始终使用原驱动，Host 在名册、列表、工作区摘要和恢复结果中标明 `runtimeId`。同一设备的公开 `sessionId` 必须唯一，多个驱动同时认领时 Host 拒绝分派。多运行时设备遇到未知归属时，客户端等恢复结果确认后再开启相应能力。

## HTTP 契约

请求和响应使用 JSON。客户端使用当前连接的身份凭据。`GET /api/status` 返回 `Status`，`GET /api/runtimes` 返回 `runtimes` 和 `defaultRuntimeId`。两者和直连 `hello` 均在顶层提供 `capabilityVersion`，即使运行时目录为空也可核对版本。客户端要求顶层和每个运行时条目的版本均达到 14。

`status`、`hello` 和 `runtimes` 共享 `RuntimeCatalog`。`status.busy` 汇总设备上的全部会话，`hello.busy` 取同一份 `roster` 里被宣告会话的值。通过 Hub 连接时，浏览器按相同规则恢复。`roster` 和 `session-state` 均返回 `SessionSnapshot`，其中 `state` 为 `idle`、`active` 或 `awaiting`。启动错误统一使用 `bootError`。

`ready`、`hello` 和 `status` 共用 `ReadySnapshot`。驱动把初始模型目录放在 `models`，会话自身的选择优先。`agentDisplay` 提供版本与解析模型的显示偏好。`authMeta` 和 `sessionMeta` 只随所有者的 HTTP 状态返回。访客使用 `GuestStatus`，按授权会话投影只读目录和待答摘要，当前会话与设备活动会话一致时才附带模型、模式和配置。

顶层 `modes` 只属于同一帧的 `sessionId`。重连时优先读取当前会话名册行的 `runtimeMode`，缺失时可按会话 ID 查询 `session-state`。`plan` 与 `permission` 独立。访客目录保留 `liveTaskCensus`、`taskOutputLiveOnly`、`subagentReuse`，用于判定任务列表完整性、输出可用时机和子代理的后续回合。

下表列出核心 POST 接口，路径均以 `/api/` 开头。成功响应含 `ok:true`。

| 路径 | 主要请求字段 | 成功响应 |
| --- | --- | --- |
| `session` | `cwd`、可选 `runtimeId`、`runtimeModel`、`runtimeEffort`、`runtimeContextWindow` | `sessionId`、已知的 `runtimeId` 和 `cwd`，指定模型时可带 `models`、`warning` |
| `sessions` | 可选 `cwd`、`cursor`、`meta` | `sessions`、可选 `nextCursor` 和 `meta`。Host 索引行在首页合并 |
| `session-summaries/workspace-list` | `{}` | `result.all_sessions`，按目录分组 |
| `session-summaries/workspace-list-recent` | `limit` | `result` 为按最近活动时间倒序的摘要数组 |
| `session-resume` | `sessionId`、`cwd`、可选 `meta` | `result`，可带 `busy`、`compacting`、`deferred`、`runtimeId`、模型和模式 |
| `session-state` | `sessionId` | `session`，含 `busy`、`awaitingInput` 和派生状态 |
| `session-rename` | `sessionId`、`title` | `result` |
| `session-close` | `sessionId` | `result`。关闭释放连接。删除统一经由 `session/archive`（`action:"deleteDirect"` 或 `action:"delete"`） |
| `prompt` | `sessionId`、非空 `blocks`、可选 `messageId`、`meta` | 受理确认。文本块为 `type/text`，图片块为 `type/data/mimeType`，`data` 为 Base64 |
| `cancel` | `sessionId` | 取消请求已提交。以回合终态为准 |
| `session/search`、`session/archived` | `runtimeId`，搜索时传 `query`、可选 `limit` | 运行时全文命中（全运行时统一经此入口，含可选 `bootstrapping` 索引中标记）或归档条目。支持流式传输的连接可通过 `Accept: text/event-stream` 获取中间结果 |
| `session/plan` | `sessionId`、`cwd` | 需 `sessionPlan` 能力，返回 `{ok, content}`，所有者与获授权访客共用此标准路径 |
| `session/archive` | `runtimeId`、`sessionId`、`cwd` 和 `action` | `archive` 归档，`restore` 恢复。`nativeDelete` 授权 `delete` 永久删除已归档会话，`nativeDirectDelete` 独立授权 `deleteDirect` 永久删除可见会话（Grok、Pi、AGY、OpenCode 统一使用此入口）。Grok 会核对归属、归档状态与工作目录，离线记录须能从本机目录唯一定位 |
| `session/catalog/*` | `runtimeId`、可选 `sessionId` 与 `cwd`（受 `catalogRuntimeScoped` 约束） | 统一通用目录与管理：`mcp/{list,manage}`、`plugins/{list,manage}`、`skills/{list,manage}`、`hooks/{list,manage}`、`agents/{list,manage}`、`workflows/list`、`changes`、`permissions/{list,manage}`、`inbox/{list,manage}`、`settings/read` |
| `session/activity` | `sessionId`，可附 `runtimeId`、`cwd` 核对目标 | `result` 包含任务、子代理、存活探测和条件性的游离提示。见[活动协议与验证记录](activity.md) |
| `task-output` | `sessionId`、`cwd`、`taskId` | `task` 为该会话的任务输出和终态 |
| `task-kill`、`subagent-cancel`、`terminal/background` | `sessionId` 和对应的 `taskId`、`subagentId` 或 `terminalId`。终止任务可传 `source` | 任务终止返回 `result.taskId` 和 `result.outcome`，结果为 `killed`、`already_exited` 或 `not_found`。其余操作通过 `result` 返回回执 |
| `session/commands` | `sessionId`，可附 `runtimeId`、`cwd` 核对目标 | `result` 为当前会话公开命令数组，空目录返回 `[]` |
| `session/branch` | `sessionId`、`runtimeId`、`cwd`、`action`，`fork` 另带 `entryId` | `list` 返回 `result.messages`，`tree` 返回 `result.tree` 扁平预览和 `leafId`，`fork`、`clone` 返回新 `result.sessionId`。`fork` 返回 `includesTurn`，排除所选轮时另带 `text` |
| `session/rewind` | `sessionId`、`runtimeId`、`cwd`、`action`，按动作传 `entryId`、`mode` 和确认字段 | `list` 返回 `points`，`preview` 返回 `previewId` 和文件影响，`execute` 返回实际 `mode`、`targetPromptIndex`、可选 `promptText`、`revertedFiles` 及 `warning` |
| `session/compact` | `sessionId`、可选 `customInstructions`（`compactNoArgs:true` 时省略） | `result` 为压缩结果；压缩期间和结束后通过 `auto_compact_*` 通知客户端 |
| `workspace/search` | `cwd`、可选 `sessionId`、`query`、可选 `limit` | `result.matches` 为工作区相对路径及匹配位置 |
| `workspace/file` | `sessionId`、`cwd`、`path`、可选 `inspect`、`imageOnly`、`chunkSize`、`offset`、`version` | 设备所有者可读取 Host 有权访问的普通文件和目录。文件返回 `mimeType`、Base64 `data`、字节数 `size`、`offset` 和 `version`。每段最多 4 MiB，非零文件偏移须携带版本，版本变化返回 409。自动显示图片时传 `imageOnly:true` 校验类型。省略 `chunkSize` 的旧客户端只接收可放入单次中转的完整文件。 |
| `workspace/git/status`、`workspace/git/diff` | `cwd`、可选 `sessionId`，diff 带 `path` 和 `staged` | 当前目录只读 Git 状态和单文件补丁 |
| `queue/status` | `sessionId` | `queue`，没有队列快照时为 `null` |
| `client-response` | 所有交互回传 `sessionId`、`requestId`、`receivedAt`、`interactionKind`，另带 `result` 或 `error` 之一 | `ok:true` 表示原连接写入成功 |
| `runtime-models` | `runtimeId`、可选 `sessionId` | `models`，包含 `currentModelId`、`reasoningEffort`、`availableModels` |
| `set-model` | `sessionId`、`modelId`、可选 `runtimeId`、`reasoningEffort`、`contextWindow` | `models` 为生效目录，可选 `warning` 表示部分设置未生效 |
| `runtime-modes`、`session/set-mode` | `runtimeId`、可选/必选 `sessionId`，写入传 `permission`、`plan`、`agentPreset` | 需 `sessionModes` 能力（含 Grok 在内的全运行时统一使用），返回 `permission`、`options`、可选 `plan`、`planDuringTurn` 与 `agentPresets` |
| `session-updates` | `sessionId`、`cwd`、分页参数 | `totalCount`、`hasMore`、`updates`、可选轮次目录和投影信息 |
| `session-info` | `sessionId` | `session`，含工作目录、Host、状态和模型 |
| `session/info` | `sessionId` | `result`，含当前模型、API、轮数和窗口 |
| `session/usage` | `sessionId` | `result`，含累计消耗、调用、费用和可选模型分项 |
| `session-stats` | `sessionId`、`cwd` | `stats`，含轮数、工具步数、时长、吞吐、命中率和窗口 |
| `git-info` | `cwd`、可选 `sessionId` | `branch`、`isWorktree`、`mainRepo` |

发送、取消、队列、应答和其他会话操作都需要显式指定 `sessionId`。创建会话时，浏览器优先使用该设备上仍可用的偏好。Host 优先选择已配置且可用的 `default_runtime`，否则按运行时 ID 升序选择第一个可用项。已有会话按原运行时分派。

`commands`、`shell`、`modelPreference`、`compact`、`clone`、`fork`、`branchTree`、`queueEdit`、`queueClear` 分别控制运行时入口。`shell` 仅接受单一文本块，块的 `_meta.bash_command` 与 `text` 必须一致。

### 队列与运行中引导

每项操作都需运行时显式支持。`hostQueue` 标明 Host 托管普通待发消息。原生后端保有自己的身份、排队顺序、锁和生命周期。普通 `Peer` 也可通过 `Start` 和 `Dequeue` 自行消费忙时输入。Host 按实际会话归属校验能力，拒绝跨运行时或目录的请求。访客不能读取队列或写入。客户端在设备握手完成、目录匹配且会话可写时开放相应入口。

| 操作 | 原生队列 | Host 托管 `followUp` | 已提交的 `steer` |
| --- | --- | --- | --- |
| 忙时 Enter | `followUp`，按原生偏好处理 | `followUp` 等待当前回合结束 | `steer` 注入当前回合 |
| Ctrl+L 新输入 | `interject` 走 `/api/interject`，只传正文 | 有 `steer` 时走 `prompt`，允许模型支持的图片 | 新 ID，原行保持只读 |
| 编辑、删除、排序 | `queueEdit`、`queueRemove`、`queueReorder` 独立授权 | 同名能力，编辑只改正文，保留块元信息和图片 | 固定在队首，不能单独改动 |
| 立即发送已有行 | `queueInterject`，由提供者决定交接 | `queueInterject`，忙时还需 `steer`，空闲时以原 ID 开始 | 禁止再次提升 |
| 清空 | `queueClear` 交给原生队列 | `queueClear` 清除待发消息 | 清除尚未送达的部分 |
| 锁定与释放 | `queueEditLock` 控制 `hold-edit`、`release-edit` | 无 | 无 |

`POST /api/prompt` 的 `meta.promptId` 与幂等键一致，单次引导带 `meta.streamingBehavior: "steer"`。只支持一种忙时行为时选用该行为，两种都支持时按 Capri 通用设置选择，`nativeFollowUpPreference` 使用原生设置。均未声明时保留草稿。Ctrl+Enter 先取消当前回合，确认原回合结束且视图仍匹配后才发新输入。托管队列在取消和失败时暂停。Host 只在运行时明确清退尚未送达的引导后，才可按能力转成普通待发消息。清空与实际送达交错时，按原先的 FIFO 身份关联 `session_interjection.interjectionId` 和实际送达的图片块。

`POST /api/queue/status` 与 `queue_changed` 使用相同快照，`queue: null` 表示尚无权威快照，`entries: []` 表示队列为空。`queueRevision` 在同一进程和会话内递增。切换设备、连接代次、运行时、会话或目录后重新对账。托管条目有 `behavior`、`version`、`imageCount` 和 `editable`，多正文块及命令行仅保留原内容。新回合先广播 `runningPromptId`，再发 `busy` 和输入回显。托管快照的 `settledPromptIds` 只保留最近 64 个已处理的身份。Host 内存队列随进程结束清除。

`queue/edit`、`queue/remove` 和 `queue/interject` 传 `sessionId`、`id` 和快照中的 `expectedVersion`，包括原生初始版本 0。两标签争用时，已生效或等待通知确认的版本返回 409。原生通知的 200 只确认写入，后续快照确认结果。`queue/reorder` 传完整 `ids`，`queue/clear` 作用于目标会话。所有写操作重试复用原 URI、原请求体和幂等键，所有者的直连与 Hub 路径共享幂等结果。交付未知先回读快照或核对历史，按 ID 对账，同文输入分别保留。明确拒绝才允许本地修改并手动发送。

#### 阶段 08A 验证范围

隔离 Chrome 的两个标签同时编辑 Pi 队列中同一版本的带图输入，分别得到 200 和 409。成功项保留原 ID 和图片，版本从 1 升至 2。真实 Pi CLI 向本机合成模型依次发送当前输入、引导、编辑后的带图输入和队尾输入，每项一次，两端最终队列均为空。丢弃队列通知及 HTTP 回执后，浏览器仅补读一次 `queue/status`，模型只收到一次该输入。清空和 Ctrl+Enter 取消后发送也按实际送达次数核对。真实 Grok CLI 的加锁、编辑和释放各成功一次，版本从 0 升至 1，模型收到更新后的正文。

### Slash 命令目录

直连 `hello`、`status`、`runtimes` 和 Hub 转发使用相同的运行时能力表。仅显式为 `true` 的能力生效。运行时命令目录需要 `commands:true`。握手未完成、名册与设备不匹配、运行时不可用或访客身份下禁止发现。

历史定位取自 `list`、`tree` 或历史信封可选的 `branchEntryId`。`forkIncludesTurn` 控制选中回合的归属，`forkCommandClones` 保留已有 `/fork` 命令语义。`rewindConversation`、`rewindFiles`、`rewindAll` 独立协商。详见[分支与回退的语义矩阵和请求示例](branches.md)。

| 来源 | 可用条件 | 参数与执行通道 |
| --- | --- | --- |
| FE 注册的界面动作 | 当前角色允许，涉及会话时需有目标 | `/help`、`/settings`、`/theme [名称]` 等由本地处理器打开面板或更新偏好 |
| 已注册的标准动作 | 对应模型、压缩、工作区、会话或分支能力可用 | `/model [模型]`、`/effort 档位`、`/compact [说明]`、`/search [文本]` 等复用相应动作和 API |
| 运行时命令、提示模板、具名工作流 | 当前会话声明 `commands` | 按 `invocation` 加用户参数走 `prompt`，忙时走已有队列 |
| 技能 | 运行时公开且允许用户调用，停用项只提示 | Pi 使用 `/skill:名称`，Grok 使用公告拼写，冲突时使用提供者的限定名 |
| 会话目标 | `host.goal` 允许查询，`host.goal.manage` 另允许修改 | 按会话所属驱动调用 `/api/host/goal/{status,set,pause,resume,clear}` |
| 通用目录与扩展面板 | 逐项检查 `catalog.*` 及管理权限（支持 `catalogRuntimeScoped` 无会话读取） | `/mcps`、`/plugins`、`/skills`、`/hooks`、`/agents`、`/workflows` 统一走 `/api/session/catalog/*`；具备 `catalog.workflows.manage` 时 `/workflow` 走工作流启动与运行控制 |
| 运行时特有操作 | 逐项检查 `{runtimeId}.*` 及管理权限 | 如 Grok 的 `/memory`、`/recap`、`/btw`、`/personas`、`/loop`、`/imagine`，DSH 的 `/team`、`/loop`、`/btw`，Codex 的 `/memory`；`/view-plan` 归入标准 `sessionPlan` 能力 |

`POST /api/session/commands` 缺少 `sessionId` 返回 400，未知会话或 `runtimeId`、`cwd` 不匹配返回 404，读期间目标改变返回 409，缺能力返回 422。Host 使用名册中的实际归属和工作目录。`result` 每项包含 `name`，可带 `description`、`source`、稳定 `id`、`aliases`、`argHint`、`invocation`、`qualifiedName`、`scope` 和 `enabled`。名称和别名是单个词，`invocation` 是含 `/` 的单个调用词，缺省为 `/` 加 `name`。脚本、文件路径、内部配置及自定义执行目标留在提供者侧。

FE 先按角色、能力和会话状态筛选。已注册的本地处理器及其别名优先，隐藏的操作名保留。独立声明原生 `/workflow` 或 `/loop` 的普通驱动按文本调用。运行时条目按目录顺序占用名称和别名，最后合并技能。比较忽略大小写，同名或冲突的技能使用提供者给出的唯一限定名。停用项可检索、禁止执行。未知命令按普通文本发送，`\/` 和行首空白可显式发送原文。

命令和管理列表按设备、连接代次、运行时、会话代次和工作目录隔离。首次使用时读取，同范围并发请求合并。`commands_update.commands` 和 `session/commands` 的 `result` 共享 `Command[]`。驱动解析原生提示、别名及来源。前端只接受当前会话的实时公告，最新公告替换可用项，完整读取补齐停用技能，历史回放跳过。插件变更、技能开关、重连及手动刷新使相关目录失效。技能和钩子管理统一调用 `POST /api/session/catalog/skills/manage` 与 `POST /api/session/catalog/hooks/manage` 并携带幂等键，结果未知先回读对应列表。访客无法读取命令目录、接收目录通知或写入。

### 设备工作区 v1

直连 `hello`、`GET /api/status` 和 `GET /api/runtimes` 在顶层返回相同的 `workspace`，见 `wire/session/workspace.go`。Hub 的注册表 `hello` 用于选择设备，客户端在选定设备或恢复连接后读取该设备的 `status`。工作区版本独立于运行时 `capabilityVersion`。

```json
{"workspace":{"version":1,"dirs":true,"mkdir":true,"pathSearch":true,"contentSearch":true,"filePreview":true,"gitRead":true,"gitWrite":true,"gitSync":true,"worktree":true}}
```

版本 1 仅启用值为 `true` 的字段。设备握手未完成、目录所属设备失配或声明不支持时关闭相关入口。缺少工作区声明时，工作区入口关闭。

路径均相对 `POST /api/`。工作区接口面向已获设备访问权的所有者，受 Host 进程的文件权限限制。访客仅能读取白名单会话的 `git-info`，Hub 固定 `sessionId` 和 `cwd`，成功响应仅含 `ok`、`sessionId`、`branch`、`isWorktree`。其他工作区接口对访客返回 403。

| 操作 | 执行者 | 规范路径 | 授权和范围 |
| --- | --- | --- | --- |
| 浏览目录、创建单层目录 | Host 文件系统 | `local/dirs`、`local/mkdir` | 分别需 `dirs`、`mkdir`，沿用设备原生路径和主目录语义 |
| `@` 路径补全 | Host | `workspace/search` | `pathSearch`，输入框引用还需运行时声明 `fileReferences:true` |
| 助手图片及文件预览与下载 | Host | `workspace/file` | `filePreview`，访客不可用 |
| `/search` 正文检索 | Host | `workspace/content` | `contentSearch`，独立于路径补全 |
| 状态栏分支、工作树 | Host Git | `git-info` | `gitRead`，访客用上述投影 |
| 状态、工作区及暂存区预览 | Host Git | `workspace/git/{status,diff}` | `gitRead`，单文件 `path`，`staged` 区分索引和工作区 |
| 提交比较、文件内容、分支列表 | Host Git | `workspace/git/{diffs,files,branches}` | `gitRead`，新面板直接展示 `diff` 的未跟踪内容，`files` 供按需读取 |
| 暂存、取消暂存、丢弃 | Host Git | `workspace/git/{stage,unstage,discard}` | `gitWrite`，显式 `paths`，丢弃只接受一项，未跟踪需 `includeUntracked:true` 并复查 |
| 按块暂存 | Host Git | `workspace/git/stage-hunk` | `gitWrite`，传 `path`、完整预览 `patch` 和 `hunk` 头 |
| 提交、切换分支、保存 stash | Host Git | `workspace/git/{commit,checkout,stash}` | `gitWrite`，仓库根目录。提交与推送分别执行 |
| 空态首发新建普通工作树 | Host Git | `workspace/git/worktree/create` | `worktree`，已有提交的仓库根目录，返回 `worktreePath`、`branch` |
| `/fork --worktree` 带历史派生 | 提供者 `WorktreeResumer` | `git/worktree/resume-session` | `gitWrite`、`worktree` 和运行时 `worktreeResume`，核对 `sessionId`、`runtimeId` 及 `sourceCwd` |

#### 本机 Git 端点

下表端点由 Host 的 `registerGitRoutes` 注册，使用本机 Git，响应在顶层返回 `ok`、`error`、`output` 或查询字段。

| 操作 | 路径 | 授权 | 参数与结果 |
| --- | --- | --- | --- |
| 初始化 | `git/init` | `gitWrite` | 选定的非仓库目录，状态返回 `canInit` |
| 推送 | `git/push` | `gitSync` | 默认 `origin HEAD`，支持 `setUpstream`，`force` 使用 `--force-with-lease` |
| 拉取 | `git/pull` | `gitSync` | 默认仅快进，可显式 `rebase` |
| 获取 | `git/fetch` | `gitSync` | 可显式 `prune`，仅用户触发 |
| 合并、变基、冲突状态 | `git/state` | `gitRead` | `state`，冲突路径相对当前目录 |
| 提交图及未推送列表 | `git/log` | `gitRead` | `commits`、`hasMore` |
| stash 列表 | `git/stash/list` | `gitRead` | `stashes` 含 `index`、`ref`、`hash`、`date`、`message` |
| 应用 stash | `git/stash/pop` | `gitWrite` | 数字字符串或 `stash@{N}` |
| 删除 stash | `git/stash/drop` | `gitWrite` | 同上，面板二次确认 |
| 创建分支 | `git/branch/create` | `gitWrite` | `branch`，可显式 `checkout` |
| 删除分支 | `git/branch/delete` | `gitWrite` | `branch`，默认安全删除，`force` 需显式传入 |

#### 工作区参数及边界

- `workspace/*` 使用 `{ok,result}`。会话操作同时传原始 `sessionId` 与对应的绝对 `cwd`，空态只传用户所选目录。搜索和 Git 操作限定在所选目录下，解析符号链接，排除文件系统根和 `.git` 元数据。子目录只允许文件级改动，整库写入、同步、普通工作树创建要求实际工作树根目录。
- Host 声明 `workspace.fileBrowse` 时，`workspace/file` 接受绝对路径、`~` 和相对会话目录的路径，支持上级目录、隐藏项和符号链接。传 `inspect:true` 只读取路径信息，返回绝对路径 `path`、可选上级 `parent` 和目录标记 `directory`。目录还返回 `total`、`pageSize` 及本页 `entries[{name,directory}]`，空目录可省略条目。`offset` 按条目计，从 0 开始。路径以 `/` 分隔。
- 两类搜索接受 `query` 和可选 `limit`，使用 Git 可见文件或有界目录遍历，遵循忽略规则。匹配位置按 UTF-16 计，路径最多 50 项。正文按大小写不敏感的字面量搜索，每行取首处，行号从 1 开始，最多 200 行，单文件 2 MiB、总读取预算 64 MiB、单行 4096 字节，返回 `files`、`totalFiles`、`totalMatches`、`truncated`。
- `status` 返回实际 `root`、`subdirectory`、`commit`、`branch`、`hasOrigin`、本地跟踪信息和两组变更。未提交仓库省略 `commit`。重命名按删除和新增呈现，最多 1000 项。单文件预览限制 256 KiB 和 1000 行。按块暂存会重新生成并核对完整补丁，只把所选修改块应用到索引，过期返回 409。二进制、截断和模式变更禁止部分写入。
- `git/log` 支持 `branch` 或优先的 `range`（`A..B`、`A...B`），`skip` 从 0 起，`maxCount` 默认 30、上限 500。`timestamp` 为作者时间的 Unix 秒，`date` 为 ISO 8601。`parents` 按 Git 顺序保留所有父提交，`refs` 是装饰文本，`message` 是标题，`body` 保留多行正文。无提交返回空数组。`diffs` 传 `from`、`to` 和可选 `paths`，面板比较首父，根提交用 `from:"empty"`。`files` 传 `paths` 和 `version`（`working`、`index` 或提交），最多 32 项、合计 2 MiB。
- 通过参数数组和字面路径调用 Git。路径搜索限 1.5 秒、正文 5 秒、状态和单文件预览 4 秒、其他 Git 查询 15 秒、写入与同步 60 秒。历史输出限 4 MiB，提交比较每次输出限 2 MiB，写入回执限 64 KiB。面板仅向已配置的 `origin` 同步，API 可指定已有远端名。只读请求关闭 Git 可选锁和传输。
- 普通工作树使用独立分支和同级新目录，分别复制索引和工作区补丁（各限 8 MiB），再复制可见的未跟踪普通文件（总计 16 MiB）。复制失败时报告已建路径供核对，保留源目录改动。带历史派生由提供者注册并恢复，客户端按回执的 `sessionId` 和 `effectiveCwd` 打开新会话。
- 写入使用 `Idempotency-Key`，同一操作重试复用 URI、原始正文与键。结果未知时先核对目录、工作树、索引或历史。客户端在设备、连接代次、运行时、会话或所选目录切换时丢弃旧响应。打开面板、手动刷新、写入结束和 Git 变化事件均重新读状态及选中预览，HEAD 相同也会刷新。

### 模型目录与选择

`modelCatalog` 表示能读已有会话目录，`modelPreview` 表示无需会话即可预览，`modelSwitch` 表示能修改目标会话，`reasoningEffort` 允许在模型列出的档位中选择，`modelPreference` 允许浏览器为该设备和运行时保存新会话偏好。只读目录可独立声明。直连 `hello`、`status` 和 `runtimes` 共用同一目录。Hub 选定设备后读取其 `status`。访客无法调用模型目录、会话创建、切换和原生配置接口。

目录读取、预览和切换分别授权。握手未完成、名册属于另一台设备、运行时不可用时禁用操作。

| 操作 | 读取来源 | 写入范围 | 最终确认方式 |
| --- | --- | --- | --- |
| 打开菜单、Slash 参数补全 | `runtime-models`，空态仅传 `runtimeId`，已有会话附 `sessionId` | 仅当前视图缓存 | 目录返回，空数组表示已读且无选项 |
| 菜单、`/model`、`/effort` | 目标会话目录和当前模型 ID | `set-model` 指定的 `sessionId` | 响应 `models`，若事件先到或响应缺值则回读目录 |
| 空态选择与首发 | 预览和浏览器偏好 | 先存单次选择，再通过 `session` 应用到新 ID | 核对模型、显式档位和窗口，出现警告或确认失败时暂停首发 |
| 设为新对话默认、恢复默认 | 浏览器既有 `capri.runtime` 运行时选择及模型偏好 | 浏览器按 `hostId` 和 `runtimeId` 分区 | 确认生效后保存，空态在创建后确认。恢复时删除本地偏好，已移除的选项在预览时失效 |
| 写入原生默认、修改自定义模型、过滤规则 | `extensions/grok/settings`、`extensions/grok/models/{list,filters}` 和提供者目录 | 显式配置入口写设备的原生配置 | `extensions/grok/models/` 下的 `set-default`、`upsert`、`delete`、`set-filters` 写完读回配置并刷新目录。`reloaded:false` 表示已保存但热加载失败 |

`ModelCatalog` 保留 `currentModelId`、`reasoningEffort` 和 `availableModels`。`modelId` 是完整且不透明的提供者标识，同名时显示并提交完整 ID。`available:false` 禁止选择。目录中的条目默认可选。`supportsReasoning:false` 清空旧档位，`reasoningEfforts` 为规范值，`effortOptions` 保留别名、标签和默认标记。`contextWindow` 为容量，`contextWindows` 为可选窗口，`contextWindowSelection` 为会话选择，单位均为 token。目录顶层 `supportsImages` 表示当前握手结果，行上的 `supportsImages:false` 可进一步限制输入。未知布尔值或容量省略，未知当前值用空串。`description`、`agentType`、`defaultEffort` 可选。

`set-model` 缺目标返回 400，归属不匹配返回 404，忙碌或压缩中返回 409，无能力或条目禁用返回 422。模型已切换但档位失败时返回 `ok:true`、`warning` 和回读值。原生会话已创建后选择失败也保留 ID 和警告。`extensions/grok/models/set-default` 附 `sessionId` 时先切换该会话，再写入原生默认配置。写入重试复用 URI、正文和 `Idempotency-Key`，直连与 Hub 所有者通路共享结果。结果未知先核对目录或会话名册。客户端合并同作用域并发读取，切设备、重连、切运行时、切目录或切会话后丢弃旧响应。

### 手动压缩

客户端仅在目标运行时可用且声明 `capabilities.compact:true` 时展示手动压缩动作。

标准请求示例

```http
POST /api/session/compact
Content-Type: application/json
Idempotency-Key: compact-8a73d43b

{"sessionId":"…","customInstructions":"保留未完成的任务"}
```

Host 按会话归属执行。受理后发布 `auto_compact_started`，名册和加载响应带 `busy: true`、`compacting: true`。压缩独立于提问回合，可用 `POST /api/cancel` 指定同一 `sessionId` 请求取消。终态为 `auto_compact_completed`、`auto_compact_failed`、`auto_compact_cancelled` 之一。手动事件统一带 `update.reason: "manual"`。成功时在终态前发布一次 `usage`，未知的占用量为 `null`。客户端收到实时完成事件后刷新会话统计，历史回放只恢复展示。

HTTP 同步等待执行结果，成功返回 `{"ok":true,"result":{…}}`。HTTP 和事件流的到达顺序可变。缺少会话 ID 或请求体无效返回 400，未知会话返回 404，忙碌、并发压缩或已取消返回 409，缺少能力返回 422。沿用 Capri 的上游错误约定，原生 JSON-RPC 拒绝可返回 200 和 `ok:false`，上游传输失败返回 502。访客无写权限。客户端断开后 Host 继续处理已提交的操作。重试沿用相同 URI、请求体和幂等键，所有者在直连和 Hub 中继间切换时共享幂等结果。

### 运行时目录与扩展接口

- 通用目录（MCP、插件、技能、钩子、代理、工作流、会话改动、权限、收件箱与只读设置）全部收敛到 `/api/session/catalog/*`，能力键为 `catalog.*`，在 `wire/session/catalogs.go` 中定义强类型结构并生成 `session.catalogs.generated.ts`。支持无会话读取的运行时声明 `catalogRuntimeScoped:true`，写入本地工作区配置的运行时声明 `catalogWorkspaceWrite:true`。
- 目录写入须提供 `sessionId`，设备级 `agents/manage` 可仅指定 `runtimeId`。Host 按会话所属驱动校验 `.manage` 权限，单个 MCP 工具开关还要求 `catalog.mcp.toggleTool`，插件开关、检查与更新分别要求 `catalog.plugins.toggle`、`catalog.plugins.check`、`catalog.plugins.update`。
- 工作流运行记录以 `runId` 标识。空成员列表可省略 `members`，客户端按空数组展示。
- 仅无法归入标准目录的供应商特有操作保留在 `/api/extensions/{runtimeId}/{action}`，路径常量定义在 `wire/session/provider.go` 和各驱动的 `*_management.go` 中。Host 只接受已注册的操作。记忆和回顾等会话操作必须传 `sessionId`，设备级配置可以省略；传入会话时 Host 核对实际归属。
- `wire/session/extensions.go` 定义各项能力与依赖。各驱动独立声明 `host.goal` 和 `host.goal.manage`，通过 `/api/host/goal/*` 读写，均需传 `sessionId`。见[能力归属与调用清单](private-extensions.md)。
- 跨运行时的 Host 状态统一使用 `POST /api/session-state`。所有者和获授权的访客都通过标准的 `POST /api/session/plan` 读取目标会话计划（由 `sessionPlan` 能力授权）。
- `!` 命令通过 `POST /api/prompt` 发送带 `_meta.bash_command` 的文本块，运行中的命令可调用 `POST /api/terminal/background` 转入后台。
- 模型目录和选择分别使用 `POST /api/runtime-models`、`POST /api/set-model`。`POST /api/subagent/message` 按 `subagentMessage` 能力向当前父会话的运行中子代理投递（受 `subagentMessageTextOnly` 约束时仅允许 32 KiB 内纯文本），参数及回执见[活动协议](activity.md)。
- 历史回放使用 `POST /api/session-updates`。账号额度由 Host 经 Magpie 查询。

### 错误和重试

Host 将 `ErrInvalid` 映射为 400，`ErrNotFound` 为 404，`ErrBusy` 和 `ErrConflict` 为 409，`ErrUnsupported` 为 422。`writeAgentError` 将上游传输失败映射为 502。上游 JSON-RPC 拒绝可返回 200 和 `ok:false`，因此调用方同时检查状态码与 `ok`。受理后的执行错误通过 `error` 事件传递。

创建、发送和应答各用独立的 `Idempotency-Key`。同一次操作的网络重试复用键、URI 和原始请求体。Host 按设备和调用身份划分幂等记录。上述操作在直连和 Hub `root` 身份下共享记录，详见[中继与写请求幂等](../internal/hub/PROTOCOL.md#41-写请求幂等idemkey--idemscope)。相同键配不同请求会得到 409，结果未知时先核对会话状态和历史。回合另外使用 `meta.promptId` 去重，缺省可用 `messageId`。进程内回合去重与可持久化的 HTTP 幂等记录具有不同的有效期。

Host 每 5 分钟和正常退出时将这段时间的 API 执行次数写入本地日志。`[api-count]` 按 Host 版本、路由模板和 HTTP 状态码分组，`direct` 与 `relay` 分别记录直连和中继次数。未匹配的 API 请求归入 `unmatched`。鉴权拦截、幂等回放和并发等待均在计数之前处理。

### 实时事件和交互

直连 SSE 和 Hub 的同一事件使用相同 `seq`。客户端按设备和当前连接纪元处理序号，按 `sessionId` 过滤会话内容。`seq` 用于投递，历史的 `msgSeq` 用于会话内定位。`trimmed` 表示正文需要从历史重建。队列、终态和请求的投递策略由 `wire/events/events.json` 统一定义。

Host 在能识别回合时给 `done`、`turn_completed`、`cancelled` 和回合错误补充顶层 `promptId`。客户端优先使用顶层 ID，兼容 `meta.promptId` 和 `update.prompt_id`。当前回合已有 ID 时，只有匹配的终态才能结束该回合。`cancelTrigger: "send_now"` 表示取消后立即发送，跳过取消提示。

| 驱动产生的信号 | Host 动作 |
| --- | --- |
| `Text`、`Thought` | 推送 `chunk`、`thought`，合并同类连续文本后持久化 |
| `ToolCall`、`ToolUpdate` | 用相同 `toolCallId` 更新工具，保存输入、输出、内容和扩展字段 |
| `Usage` | 独立处理 `Context` 窗口快照和 `UsageDelta` 单次消耗 |
| `Model` | 更新模型、API 和窗口容量 |
| `Dequeue` | 运行时已接手下一条输入。引导消息以 `session_interjection` 在当前回合显示，保留原 `promptId`。普通队列消息先结束上一回合，再切换到新 `promptId` 并广播队列 |
| `Done`、`Cancelled`、`Failed` | 结束当前回合，写入 `turn_completed`，广播 `done` 和 `stopReason`。失败时还会发送 `error` |
| `Sink.Ask` | 生成 `requestId`，保存待答状态，推送 `client_request`，完成时推送 `client_request_resolved` |

#### 交互协商与时序

运行时显式声明 `clientResponse:true` 后，客户端才允许应答。握手未完成、设备或目录过期、运行时不可用、会话未锚定和访客视图都隐藏交互入口。`permissions` 表示该运行时提供工具审批策略，提问与审阅卡统一由 `clientResponse` 与 `PendingReq.interactionKind` 驱动。Pi 未安装审批扩展时，普通 `ctx.ui.confirm` 仍可应答。

1. 驱动通过 `Sink.Ask(Interaction, reply)` 给出选项、文本限制和原连接回调。可提供在该连接内唯一的 `NativeID`，重复投递在连接换代前只处理一次。原生后端直接关联其 JSON-RPC ID、会话和原进程的写端。浏览器只使用 Host 分配的不透明 `requestId`。
2. Host 在待答表登记后发布 `client_request`。实时事件和 `pendingRequests` 快照共用 `PendingReq`，包含 `sessionId`、`requestId`、`interactionKind`、`receivedAt`、可选 `deadlineAt`和 `params`。按 `interactionKind` 展示卡片，原生请求还可携带 `method` 和 `permissionMeta`。时间均为 Unix 毫秒，重连保留原起点和截止时间。审批默认 15 分钟。托管提问和输入卡片读取当前回合的 `meta.questionTimeoutSecs`，默认 1800 秒，最大 86400 秒，0 关闭 Host 计时。驱动显式指定的更短期限仍然生效。Grok Build 的原生提问从通用设置同步到 `[toolset.ask_user_question]`。
3. FE 按设备、连接代次、运行时、会话和工作目录核对结果。实时、重连和状态快照沿用同一组卡片。客户端跳过过期和已解决的请求，补拉事件通过 `status` 对账。历史回放只展示记录。未知类型显示错误或由驱动安全取消。
4. Host 按实际归属和创建时间定位请求，校验选项和载荷后原子认领。多标签、取消、计时器和退出共享结算路径。移除待答项、更新 `awaitingInput`、广播 `client_request_resolved` 后才对原连接写一次。原进程退出时直接撤销待答项。写失败也终止认领，托管回合失败时保留后续普通待发。客户端断线期间仍可由其他标签应答。
5. 成功返回 HTTP 200 和 `ok:true`。非法载荷或交互类型不符返回 400 并保留原请求，错误归属、旧时间戳、过期或已被认领返回 404，缺能力返回 422，原连接写入失败返回 502。使用相同 URI、请求体与 `Idempotency-Key` 的重试回放首次结果。回执丢失或不完整时先查询 `status`，只有仍待答的同一请求才可手动重试。

#### 超时与撤回

- Host 到期广播 `timedOut:true`。客户端按绝对截止时间收卡、提示超时，不替用户提交。托管驱动收到取消；Grok 权限和提问分别收到原生的取消结果（提问不提供答案），其他 Grok 审阅请求收到 `-32002`。超时不会自动批准。
- Grok 提问优先读取子进程的 `GROK_ASK_USER_QUESTION_TIMEOUT_ENABLED` 和 `GROK_ASK_USER_QUESTION_TIMEOUT_SECS`，其次读取用户配置。原生 `interaction_resolved` 可以提前撤回同会话、同工具调用的请求，Host 不重复回写。单独的审阅结束不产生新回合，真实回合仍由运行时结束。
- DSH 的 2 小时执行时限不计入交互等待；多个请求重叠时，最后一个结束后才继续计时。Grok 仍有 30 分钟的 prompt RPC 预算，等待用户期间耗尽该预算不视为回合失败。
- 需要完成通知的 MCP 链接在接受后另等 15 分钟。到期只关闭本地等待提示，不重复应答，也不代表外部授权已取消。

#### 应答载荷

- 所有卡片走 `POST /api/client-response`，按原请求回传 `sessionId`、`requestId`、`receivedAt`（正整数毫秒）和 `interactionKind`，并且只传 `result` 对象或非空 `error` 字符串之一。Host 拒绝未知的顶层字段。例如 `{"sessionId":"S","requestId":"R","receivedAt":1700000000000,"interactionKind":"permission","result":{"outcome":"accepted","optionId":"once"}}`。
- 普通卡片使用 `select`、`permission`、`input` 或 `editor`。`params.questions` 提供题目和选项，`allowInput`、`prefill`、`multiline` 等位于 `params`。提交时传 `result.outcome="accepted"` 和原始 `optionId`，允许输入时也可改传 `value`，保留空串、缩进和尾换行。取消只传 `result:{"outcome":"cancelled"}`。
- 原生 `question` 和 `questions` 按每题的 `multiSelect` 校验 `answers` 数组及 `annotations`，计划访谈保留 `skip_interview`、`chat_about_this` 和 `partial_answers`。`plan`、`diff_review`、`folder_trust` 和 `mcp_elicit` 保留专用卡片、原生结果和反馈字段。
- Grok 权限卡用 `permissionMeta:true` 标识。Host 按原始 `optionId` 精确匹配，`allow-once` 与 `enable-always-approve` 即使同为 `allow_once` 也各自独立。选择全局模式时，其他待答卡仍需用户决定。可在 `result.scope` 中指定授权范围。`allow-always-command` 接收非空 `commandParts` 及 `isGlob`，通配模式只接受一个模式。`allow-always-mcp` 校验 `kind` 及 `tool_name` 或 `server` 与选项元数据是否匹配。拒绝并跟进时传 `outcome:"cancelled"` 和 `followupMessage`，适配器转换为 `reject_once` 和 `_meta.followup_message`，无法确定唯一拒绝目标时取消。
- Hub 对访客只发布授权会话的状态刷新信号，`pendingInput` 仅含最早待答类型、数量和收到时间。未知类型记为 `other`。完整历史、轻量历史和单行详情去除私有交互及工具问答载荷，保留分页与序号。Host 仅在轻量投影副本上标记 `privateInteraction`，旧数据通过工具元数据及输入输出标签识别。访客调用应答、队列和原始补拉接口返回 403。

#### 阶段 08B 验证范围

隔离 Host、Hub 和 Chrome 使用真实 Pi、Grok CLI 与临时会话。Pi 有无工具审批扩展分别验证工具调用和 UI 确认，多行编辑覆盖空串、缩进、预填和尾换行。审批时已有两条待发，同意、拒绝、超时和断线重连四组共 12 条输入依次各送达一次，结束后 `busy=false`、`awaitingInput=false`。两标签反向应答得到 200 和 404，仅写入一次，两个标签都清卡。丢失 HTTP 回执后只补一次状态查询。Grok 验证原始权限 ID、多题单选加多选、原生分叉及文件回退冲突。访客在待答、结算、刷新时通过 HTTP、WS、轻量与完整历史和详情均只看到允许的摘要，所有者历史保留原文。最小驱动和 RPC 驱动分别使用内存夹具及真实管道子进程验证应答归属、载荷和次数。

### 历史与统计

`turnIndex=N` 获取末尾 N 个用户回合，优先于 `offset/limit`。负 `offset` 从末尾计算。`promptStarts` 和 `promptPreviews` 按轮次对应，归一化历史按 `msgSeq` 排序。`detail=meta` 省略 `updates`。`lite` 生效时返回 `projected` 和 `omittedBytes`，缺少标记时按完整历史处理。原生后端可额外支持 `stream`、`chunkSize` 和侧问记录。

实现 `NativeHistory` 的驱动负责保存对话。Pi 回放、统计和分支直接读取原生 JSONL。回合开始时 Host 记录原生文件长度，重连时读取该位置之前的历史，再拼接内存里的当前回合。回合结束后以 Pi 已保存的内容为准。`HistorySource.Limit` 只约束单次读取，零值表示读取完整文件。读取已回收会话的历史或统计无需启动 Agent。

`CAPRI_HOME/sessions` 保存会话索引和隐藏标记。Pi 的首条提问预览仅用于内存展示，已落盘会话的标题从原生文件恢复。旧版 Pi 索引里的 `nativeBytes` 和本地 JSONL 增量在回放时忽略。缺少原生历史接口的托管驱动继续使用 Host 的 JSONL 记录。

#### 统计能力与读数边界

`sessionInfo`、`sessionStats`、`contextUsage` 和 `sessionUsage` 分别显式声明。握手未完成、目录与所选设备不匹配、运行时不可用时暂停相关读取。

| 读数 | 来源和单位 | 合并方式 |
| --- | --- | --- |
| 当前窗口 | `usage.used/size`、`session_status.context_window`、`stats.context`、`session/info.context`，单位 token | 当前分支快照覆盖旧值。`used:null` 表示待更新，`used:0` 是真实零。压缩成功后丢弃先前占用。`tokens_after` 可能是估算值 |
| 会话统计 | `session-stats` 含用户轮数、工具步数、耗时毫秒、吞吐 token/s、会话 token 和可用的美元 `costUsd` | `NativeStats` 按历史聚合，`LiveStats` 以累计快照替换对应字段。原生 Bridge 的历史统计按当前保留的回合计算 |
| 会话用量 | `session/usage` 的累计 `modelCalls`、`turns` 或原生 `numTurns`、`modelUsage`、`costUsdTicks` | 一次提问可触发多次模型调用。总量与分项口径不同步时省略分项。1 美元为 10¹⁰ ticks。缺失费用为未知，估算带 `costEstimated`，部分费用带 `costIsPartial` |
| 账号额度与用量 | `GET /api/host/magpie/usage?period=today&mode=open`，周期可选 `today`、`7d`、`30d` | `open` 先返回用量，后台读取 Magpie 额度和过期的 agy 额度。`refresh` 还会跳过 agy 缓存。切换周期或收到 `refreshing: true` 时用 `read` 读取当前额度和指定周期用量。省略模式时同步读取。账号的 `stale` 标记旧读数，部分失败时附 `quotaError` 或 `usageError`。网关默认使用本机 Magpie 端口，可通过 `CAPRI_MAGPIE_URL` 和 `CAPRI_MAGPIE_TOKEN` 指定 |
| 设备性能 | `GET /api/host/performance` 的 Host CPU、内存、进程与 RSS | 仅由可见性能面板拉取。统计接口不启动系统采样 |

`UsageDelta` 表示一次调用消耗。`inputTokens` 包含缓存读和写，`outputTokens` 包含 `reasoningTokens`，总计不重复加分项。命中率按汇总后的缓存读除以汇总输入，限制在 0 到 1。缺模型归 `unknown`。Bridge 将 `turn_completed` 和 `response_completed` 上的 usage 视为每轮累计，同一个会话和 prompt 只取首条有效用量。

托管会话从 `usageSeq:0` 起步，只为带调用增量的实时 `usage` 递增，`modelId` 指示归属。统计快照可带 `stats.usageSeq`，表示已覆盖的最后一次调用。Host 读取期间跨越调用、原生文件或在线 RPC 在运行中可能领先事件流时省略该边界。序号仅在同一 Host 进程和会话内有效。FE 按设备、连接代次、运行时、会话切换代次和工作目录隔离，只把与快照连续的调用加入累计。历史 `msgSeq`、整轮累计 usage 和仅有窗口的通知均不推进累计。重连后重新取基准，缺号时等待校正。

## 接入一个驱动

需要预热或常驻服务的驱动可实现 `protocol.BackgroundDriver`。Host 调用 `StartDrivers` 后，每个可用驱动的 `RunBackground` 最多启动一次，关闭时取消上下文并等待退出。进程级事件用 `runtimeId` 标明归属，`sessions_changed` 刷新整台设备的名册。原生会话和通用会话都通过 `internal/timeline` 生成 `lite` 历史。

实现 `Driver.Info` 和 `Driver.Open`，在 `internal/adapters/builtin.go` 的 `adapters.Builtins` 中注册。`Info` 返回稳定唯一的 ID、名称、可用性和能力表。`sessionInfo`、`sessionStats`、`modelCatalog`、`clientResponse`、`images`、`permissions`、`interactiveQuestions`、`steer`、`followUp`、`modelSwitch`、`reasoningEffort`、`modelPreview`、`contextUsage`、`sessionUsage` 按实际能力声明。

`Open` 读取 `OpenOptions`，返回 `Peer` 和 `OpenResult`。创建成功后回传原生 ID，恢复时校验身份并遵守 `RequireFile`。若无法恢复所需文件，返回错误。Host 负责持久化并保留既有统计字段。`Peer` 实现 `Start`、`Cancel`、`Close` 和 `Done`。`Start` 的上下文限制受理时间，长回合在受理后独立运行。每次打开获得独立的 `Sink`，能识别归属时在事件里带上 Capri 的 `TurnID`。Host 丢弃已退出连接和旧回合的迟到事件。

| 可选实现 | 所属对象 | 用途 |
| --- | --- | --- |
| `ModelPreviewer` | Driver | 不打开目标会话即可查询模型目录 |
| `Models` | Peer | 查询和选择该会话的模型、思考强度 |
| `Commands` | Peer | 返回会话可用的原生命令、提示模板和技能元数据 |
| `NativeHistory` | Driver | 发现原生会话并按需将原生历史转换为会话事件 |
| `SessionArchive` | Driver | 从原生目录发现和回放会话，包括 Host 新建的 Codex、DSH 会话。首条提问前可在原生记录创建前打开空草稿，之后回合开始时固定原生历史，实时增量只在内存中缓存 |
| `NativeMetadata` | Driver | 从已知原生文件恢复会话标题和更新时间 |
| `NativeStats` | Driver | 按原生来源与时间窗聚合 |
| `LiveStats` | Peer | 用在线累计快照刷新统计 |
| `SessionStore` | Driver | 自管会话目录、历史、连接和事件，供 Host 借用已连接的 Peer |
| `SessionIDMatcher` | 自管目录的 Driver | 识别尚未加载的原生历史 ID |
| `SessionExtensions` | Driver | 注册会话私有操作的相对路径 `Name`、能力键 `Capability`、空闲要求 `Idle` 和执行函数 `Run` |
| `Goals` | Driver | 为会话提供 `host.goal` 和 `host.goal.manage`，使用公开会话 ID |

一个 Host 可同时注册多个 `protocol.SessionStore`。单个自管目录的分页游标原样透传，多个目录用组合游标分别续读。离线读取时，至多一个 `protocol.OpaqueSessionStore` 接管索引、名册和 `SessionIDMatcher` 均未认领的原生历史 ID。Grok 由 `internal/adapters/grok` 注册，自主管理原生会话、队列、审批和历史，直接向同一事件总线发布终态。

`protocol.SessionExtensions` 的能力键以驱动 ID 开头，例如 `example.notes.manage`。Host 核对会话、运行时、工作目录、授权和空闲要求，将解析出的 `HistorySource` 与操作参数分别交给 `Run`。Grok 的记忆操作和回顾使用这个接口，管理操作通过 `protocol.ProviderExtensions` 注册，并由 Host 校验目标、授权与工作区写权限。可参考[独立驱动的扩展和目标测试](../internal/server/session_extensions_test.go)。

## 验证入口

`internal/server/runtime_protocol_test.go` 使用只实现六个必需方法的驱动验证创建、发送、审批、工作区、历史和统计，并用模拟 Grok 验证混合路由。`internal/adapters/rpc/pool_test.go` 使用子进程验证 Codex 和 DSH 的原生协议恢复。`internal/runtime/manager_test.go` 覆盖旧索引、并发创建、回合归属、重连、审批超时和队列。

在 Host、Hub、Hub 的 `wire` 子模块中分别运行 `go test ./...`。在 Host 仓库执行 `CAPRI_E2E_HUB=/path/to/acp-hub go test -tags e2e ./internal/hub -run TestE2EHubBinary -count=1` 可验证真实 Hub 二进制与 Host 客户端之间的 QUIC 和 WebSocket 中继。
