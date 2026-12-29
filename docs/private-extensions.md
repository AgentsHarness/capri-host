# 私有扩展、输入能力与路由

## 用户入口与能力归属

在「设置 → 高级 → 高级功能」打开当前运行时支持的代理、人格、记忆和目标。`host.goal` 可独立提供会话目标。`/agents`、`/personas`、`/memory`、`/dream`、`/flush`、`/remember`、`/goal` 在默认 `/` 列表和 `/help` 中收起。输入部分命令名可搜索，完整命令可直接执行。驱动已声明但拒绝的操作保留命令名及别名。其他驱动可以发布自己的同名原生命令。运行中的目标和待答卡仍在会话中显示。

前端的 `store/chat/runtimeFeatures.ts` 定义可选功能。所有运行时的通用目录统一由 `store/chat/providers/catalog.ts` 按 `catalog.*` 与运行时特征能力自动装配，无需供应商分支；仅 `store/chat/providers/grok.ts` 和 `dsh.ts` 保留各自特有能力。面板和通用操作通过 `store/chat/extensions.ts` 的 `feature` 查询可用功能，读写与细粒度动作分别核权。跨异步步骤的操作用 `currentFeature` 再次核对设备、运行时、会话和权限。

| 归属 | 声明与依赖 | 使用位置和行为 |
| --- | --- | --- |
| Host 工作区 | 独立的 `workspace.version` 和各读写键 | 目录、路径、内容搜索、Git 与工作树。会话历史恢复再检查 `worktreeResume`。详见[设备工作区](capri-protocol.md#设备工作区-v1) |
| 标准驱动与特征能力 | `compact`、`sessionPlan`、`nativeHistorySearch`、模型、`commands`、统计、分支与回退、队列、`clientResponse`、活动（含 `liveTaskCensus`、`taskOutputLiveOnly`、`subagentReuse`）及行为特征（`deferModelPreview`、`inputPrediction`、`skillBlockInput`、`skillColonPrefix`、`subagentMessageTextOnly`、`processSharedMode`、`deviceAgentDisplay`、`catalogRuntimeScoped`、`catalogWorkspaceWrite`） | 沿用模型选择器、命令目录、计划查看、全文检索、输入框、历史、交互卡和后台任务面板，驱动负责原生 ID 与生命周期 |
| 标准输入 | `images`、`imageHandshake`、`shell`、`queueShell`、`literalSlashBlock`、`literalSlashPadding` | 图片、`!` 模式、忙时命令和字面斜杠分别判断。Host 在发送或排队前复核图片与 shell |
| 通用目录（全运行时） | `catalog.{mcp,plugins,skills,hooks,agents,workflows,changes,permissions,inbox,settings}` 及 `.manage`、细粒度 `catalog.mcp.toggleTool`、`catalog.plugins.{toggle,check,update}` | `/mcps`、`/plugins`、`/skills`、`/hooks`、`/agents`、`/workflows`、会话代码改动与只读设置全部走 `/api/session/catalog/*`。具备 `catalogRuntimeScoped` 时 MCP/插件/代理可在无会话时读取；具备 `catalogWorkspaceWrite` 时写操作受工作区写权限约束 |
| 会话目标 | `host.goal`、`host.goal.manage` | 高级区域填目标与独立 Token 预算，或 `/goal 完成检查 --budget 12345`。`/goal status`、`/goal pause`、`/goal resume`、`/goal clear` 查看、暂停、恢复和停止。会话所属驱动实现 `protocol.Goals`。Grok 在 `internal/acp/goal.go` 中使用原生会话发送后续 prompt，按 usage 估算预算 |
| Grok 特有能力 | `grok.personas`、`grok.memory`、`grok.settings`、`grok.models`、`grok.terminal`（各可带 `.manage`）、`grok.mode`（依赖 `permissions`，仅用于权限规则重置与原生默认配置）、`grok.fs`、`grok.btw`、`grok.recap`、`grok.loop`、`grok.media`、`grok.scheduler`、`grok.restart` | 人格、记忆、原生 TOML 偏好、自定义模型、终端管理、权限规则重置、笔记预览、旁问、回顾、循环、媒体命令、计划任务删除与重启（权限与 Plan 切换统一走标准 `sessionModes`） |
| Codex / DSH / Pi 特有能力 | `codex.{context,files,memory,processes,realtime,submissions,turns}`、`dsh.{documents,schedule,share,sidechat,team,terminal}`、`pi.session`（及各自 `.manage`） | 仅保留前端实际消费的供应商专属能力（如 Codex 记忆与输入预测、DSH 团队/日程/旁路对话、Pi 重试中止） |

### 版本和隔离

会话协议 v14 的版本、扩展能力和内置路径分别定义在 `acp-hub/wire/session` 的 `runtime.go`、`activity.go`、`catalogs.go`、`details.go`、`hub.go`、`library.go`、`git.go`、`events_payload.go`、`extensions_payload.go`、`extensions.go`、`provider.go` 和 `*_management.go` 中。直连 `hello`、`GET /api/status`、`GET /api/runtimes` 在顶层和各运行时条目中给出 `capabilityVersion`（当前为 14）。Hub 选中设备后读取该设备的状态。Host 与 Hub 使用 wire v3。

- 运行时必须显式声明能力。`.manage` 依赖对应基础键，`catalog.mcp.toggleTool` 依赖 `catalog.mcp.manage`，`catalog.plugins.{toggle,check,update}` 依赖 `catalog.plugins.manage`，`grok.mode` 依赖 `permissions`。`internal/runtime/extensions.go` 核对驱动命名空间、已绑定的操作及依赖授权。启动时只挂载可用驱动的操作，请求时重新读取可用状态和授权。
- Host 根据公开 `sessionId` 查找会话所属驱动。`runtimeId` 和目录用于核对目标。多个驱动同时认领同一 ID 时 Host 拒绝分派。设备级代理设置、人格和模式等操作可省略 `sessionId`，传入时同样核对归属。
- FE 通过 `src/store/chat/extensions.ts`、`commandAccess.ts` 和 `workspace.ts` 核对已握手设备、连接代次、运行时、会话、切换代次、工作目录、角色和当前声明。握手待定、目录过期、离线和访客均关闭私有面板与自动请求。连接报错时允许具备重启能力的所有者重启。切走再切回也会丢弃旧响应。会话建立或历史加载中暂停会话动作，设置或恢复目标、记忆整理等还需空闲。
- Hub 只向访客公布获授权会话的运行时及允许读取的活动、统计与 `sessionPlan` 能力。访客读取会话计划时与所有者统一使用 `POST /api/session/plan`，Hub 按授权重建 `sessionId` 和 `cwd`。访客只能看到待答摘要，无法提交应答或执行管理操作。
- `internal/server/extension_access.go` 检查目标字段。缺少必需的 `sessionId`、目标冲突或重复的 GET 目标参数返回 400。跨归属或缺能力返回 404 或 422，忙碌或冲突返回 409。原生 Git 与文件写入另受工作区写权限约束。
- 写请求重试复用 URI、请求体和 `Idempotency-Key`。交互、目标和私有扩展的直连与 Hub `root` 请求共享幂等记录。相同键配不同操作、查询串或正文会返回 409。回执未知时先读回核对。原生 JSON-RPC 拒绝可能返回 HTTP 200 和 `ok:false`。

### 输入、历史与搜索

`canUseImages` 同时约束选择、粘贴、拖入、排队和发送。DSH 和任何声明 `imageHandshake` 的驱动在草稿态按支持 `modelPreview` 的预览目录判断图片输入，当前模型行可显式关闭图片；发送前由会话握手复核，会话建立后要求实时模型目录的 `supportsImages` 为真。Host 的 `internal/runtime/input.go` 根据实际会话复查。纯文本无需额外读模型目录。

工具结果与结构化格式由 Host 统一标记在工具载荷的 `toolFormat`（如 `pi.text.v1`、`dsh.file.v1`、`patch.v1`、`plan.steps.v1`、`question.answers.v1`、`question.draft.v1`）、`mediaMime` 与 `taskFold` 字段上；`src/scrollback/toolResult.ts` 仅对缺少格式标记的历史归档记录按运行时兜底识别。DSH 用 Host 索引中保存的原生 ID 恢复会话，读取已有的归一化历史。Pi 的原生 JSONL 和 Grok 的 `updates.jsonl` 仍由各自驱动读取，Grok 按日志顺序应用回退标记。历史边界、源文件隔离、回退预览与执行见[分支及回退契约](branches.md)。

名册从已加载的会话和工作区按标题、目录及末轮摘要立即检索。当前运行时声明 `nativeHistorySearch` 时（包含 Grok、Codex、DSH、AGY、OpenCode），统一经 `POST /api/session/search` 附加全文或原生摘要结果（支持可选 `bootstrapping` 索引中标记），按会话 ID 合并，优先保留名册标题。新会话优先使用本设备仍可用的偏好，再选 Host 默认和首个可用驱动。模型偏好按设备和运行时保存。

## HTTP 路由与授权

会话操作使用公开 `sessionId`。标准接口由 Host 按归属分派。私有扩展使用 `/api/extensions/{runtimeId}/{action}`，由 Host 在启动时绑定具体操作。客户端从生成的 `SESSION_PATH` 取路径，原生 RPC 方法名由适配器选择。

| 操作 | HTTP 路径 | 授权和请求范围 |
| --- | --- | --- |
| 工具审批、提问与编辑 | `POST /api/client-response` | `clientResponse`。原样回传 `sessionId`、`requestId`、`receivedAt`、`interactionKind`，另传 `result` 或非空 `error` 之一。见[应答载荷](capri-protocol.md#应答载荷) |
| 会话目标 | `POST /api/host/goal/{status,set,pause,resume,clear}` | 查询需 `host.goal`，写入还需 `host.goal.manage`。设置和恢复要求空闲。`set` 传 `objective` 和可选 `tokenBudget`，响应在 `goal` 中 |
| 会话状态、历史、计划与活动 | `POST /api/session-state`、`POST /api/session-updates`、`POST /api/session/plan`、`POST /api/session/activity` | 按会话取数，计划需 `sessionPlan`，活动内容取决于[各项活动能力](activity.md) |
| 模式与模型 | `POST /api/runtime-modes`、`POST /api/session/set-mode`、`POST /api/runtime-models`、`POST /api/set-model` | 模式需 `sessionModes`（全运行时统一，含 `planDuringTurn` 实时 Plan 切换）；模型分别需 `modelCatalog`、`modelSwitch`（空态预览需 `modelPreview`） |
| 通用目录与管理 | `POST /api/session/catalog/{mcp,plugins,skills,hooks,agents,permissions,inbox}/{list,manage}`、`workflows/list`、`changes`、`settings/read` | 按目录和子动作分别授权。`catalogRuntimeScoped` 支持已声明的无会话读取。除设备级 `agents/manage` 外，目录写入均要求 `sessionId` |
| 工作区 | `POST /api/workspace/search`、`POST /api/workspace/content`、`POST /api/workspace/git/*` | 依设备[工作区能力](capri-protocol.md#设备工作区-v1)分别授权 |

下表为 Grok 保留的供应商特有操作，路径相对 `/api/extensions/grok/`，省略方法时为 POST。

| 操作 | 路径 | 授权和请求范围 |
| --- | --- | --- |
| 旁问与笔记读取 | `btw`、`fs/read-file` | 分别需 `grok.btw`、`grok.fs`，旁问传 `sessionId` |
| 记忆和回顾 | `memory/list`、`memory/{toggle,flush,dream,rewrite,forget}`、`recap` | 分别需 `grok.memory`、`grok.memory.manage`、`grok.recap`，均传 `sessionId`。`flush`、`dream`、`rewrite` 要求空闲 |
| 人格管理 | `GET personas`、`personas`、`personas/delete` | 检查 `grok.personas`，写入另需 `.manage` |
| 设备设置与模型配置 | `GET settings`、`settings`、`models/{list,filters,set-default,upsert,delete,set-filters}` | 分别检查 `grok.settings`、`grok.models`，写入另需 `.manage`。设置 `permission_mode` 还需 `grok.mode` |
| 终端、调度与重启 | `terminal`、`terminal/manage`、`scheduler/delete`、`restart` | 分别需 `grok.terminal`、`grok.terminal.manage`、`grok.scheduler`、`grok.restart` |
| 权限规则重置 | `mode/reset` | 需 `grok.mode` 和 `permissions`（权限与 Plan 切换已统一走标准 `POST /api/runtime-modes` / `POST /api/session/set-mode`） |

## 接入与验证

驱动实现 `protocol.SessionExtensions` 时，为每个操作声明相对路径 `Name`、能力键 `Capability`、空闲要求 `Idle` 和执行函数 `Run`。Host 将已核对归属的 `HistorySource` 与请求参数交给驱动。Grok 的记忆和回顾使用这条路径。

设备和工作区操作通过 `protocol.ProviderExtensions` 声明。驱动从 wire 常量选取固定路径，声明读写授权、会话要求、活动上下文和工作区写入需求。Host 拒绝重复注册、跨命名空间绑定和重复的目标查询参数。已校验的会话和目录通过 `ExtensionRequest` 传入。Grok 的[管理操作表](../internal/adapters/grok/extensions.go)包含模型配置、MCP、技能和原生维护等操作。仅通过提示词执行的私有能力由 `protocol.PromptExtensions` 声明。

参见[会话扩展和目标测试](../internal/server/session_extensions_test.go)及[归属与权限测试](../internal/server/extension_access_test.go)。

`TestIndependentStoresUseResolvedCoreAndCapabilities` 和 `TestOpaqueStoreRequiresExplicitSessionAndOwnsNativeHistory` 核对多驱动归属及原生历史。`TestIdempotencyOwnerRoutes` 核对直连和中继重试。Hub 的 `TestGuestIgnoresPrivateAndUnknownExtensions` 与 wire 的 `TestNativeExtensionDependencies` 分别核对访客投影和能力依赖。

### 阶段 11 的设备与运行时验证记录（2026-12-15）

本节记录会话协议升级前的独立采样。当时装配了 12 个 GET、195 个 POST，共 204 个不同路径，其中 Grok 校验组有 119 个入口。新增的 `POST /api/host/detect-runtime` 是设备配置操作，沿用设备鉴权。配置读写、运行时探测和能力回读见[运行时设置](runtimes.md#配置与选择)。

按请求方法和去掉查询参数的路径，核对当时仅有前端封装或没有前端调用路径的 45 项操作。11 月 24 日至 12 月 15 日 14:17，Hub 中继开始记录 10,471 次，本机 Host 中继响应 7,466 次。12 月 15 日 13:57 至 14:37 本机 Host 直连和中继计数的九个窗口共 2,801 次。三组样本中这 45 项均无命中。Hub 与本机中继流量重叠，直连样本仅覆盖一台设备的短时窗口。

当时删除了 FE 中仅有封装的 28 项和相应幂等清单项。Host 将 6 个无参方法、4 个文件操作和 2 个从工作树创建的变体合为 4 组处理逻辑。方法常量绑定在路由注册处，保留逐路由的能力、归属、写入权限和参数过滤。`TestFixedExtensionMethods` 和 `TestExtWireKeys` 校验转发到原生进程的方法与实际载荷。

- 仅切换设备并发发出的首轮名册和工作区请求允许跨目标设备的首次握手。握手确认的活跃会话与返回数据冲突时补拉相应资源。设备切回、再次握手、断线、身份变化和旧响应由 `switchTiming.test.ts` 覆盖。
- 线上四台设备经过两次独立 WebSocket 握手、九次订阅和状态查询，目标设备 ID 一致。临时 Hub 同时连接 `dev-c2350e5` 和新版 Host，覆盖旧版设置降级、断线后按序号补拉、两条 Pi 原生会话的重启恢复及访客隔离。访客请求同设备未授权会话的普通历史时，Hub 将目标固定到授权会话。跨设备、配置、探测、发送以及伪造父会话的请求返回 403。
- Codex CLI 0.177.4 与 DSH 0.2.2-rc.5 使用隔离配置和本地合成模型，覆盖模型与强度、图片、工具命令、拒绝审批、立即取消和恢复后的上下文。DSH 先写入 prompt 再异步等待结果，审批只含工具 ID 时补上当前会话的命令和权限范围。`TestNativeRPCSession` 使用 `CAPRI_TEST_CODEX_BIN` 与 `CAPRI_TEST_DSH_BIN` 指定真实可执行文件。

后续验证可补充其他设备的直连调用窗口、自定义模型写入、MCP OAuth 和付费模型长回合。分支和文件回退按[分支契约](branches.md)单独核对。
