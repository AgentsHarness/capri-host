# Capri 会话与运行时协议

Capri 用一套会话接口连接浏览器、Host 和多种 Agent。客户端以 `hostId` 选择设备，以 `sessionId` 定位会话，以 `runtimeId` 和 `capabilities` 决定可以执行的操作。Host 在进程内加载驱动，Hub 负责配对、授权、中继和事件投递。Host 与 Hub 继续使用 wire v3。

## 实现入口

| 使用者 | 契约 | 实现或示例 |
| --- | --- | --- |
| 驱动作者 | [Driver、Peer、Sink 和能力接口](../internal/protocol/runtime.go) · [驱动事件](../internal/protocol/event.go) | [最小驱动与 HTTP 测试](../internal/server/runtime_protocol_test.go) · [Pi](../internal/adapters/pi/pi.go) · [RPC](../internal/adapters/rpc/pool.go) |
| Host 作者 | [Sessions](../internal/protocol/sessions.go) · [HTTP 服务需要的接口](../internal/server/bridge_api.go) | [Manager](../internal/runtime/manager.go) · [注册入口](../cmd/capri-host/main.go) |
| 客户端作者 | `github.com/AgentsHarness/capri-hub/wire/session` | [HTTP 路由](../internal/server/routes.go) · [SSE](../internal/server/http.go) |
| 中继实现者 | `wire/PROTOCOL-V2.md` 的 v3 帧与 `wire/events/events.json` 的事件属性 | [Host 中继](../internal/hub/PROTOCOL.md) · [事件总线](../internal/eventbus/bus.go) |

`acp-hub/wire/session` 定义会话路径、JSON 字段、能力版本与依赖。当前运行时的 `capabilityVersion` 为 10，设备工作区和中继帧各自独立版本化。在该目录执行 `go run ./gen` 可更新相邻前端仓库的 `src/api/types/session.generated.ts`，执行 `go run ./gen -check` 核对标准路径、私有路径映射、能力版本、依赖和工作区字段。客户端应容忍未知响应字段、事件和能力键。驱动 SPI 位于 Go 的 `internal` 目录中，随 Host 编译。

## 从一个最小会话开始

1. 直连时订阅 `GET /events`，首帧 `hello` 提供设备状态和运行时目录。经 Hub 时，浏览器连接 `/ws/fe`，选择设备并发送 `{"v":1,"type":"subscribe","host":"device"}`，再读取 `/api/status?host=device`。切换会话时发送 `{"v":1,"type":"viewing","host":"device","session":"S"}`。中继的 HTTP 路径沿用下表，附加 `host` 查询参数。
2. 从 `GET /api/runtimes` 选择 `available` 为真的运行时。创建请求示例为 `POST /api/session`，正文 `{"runtimeId":"pi","cwd":"/work/repo"}`。保存响应中的 `sessionId`。下文以 `S` 代指这个值。
3. 发送 `POST /api/prompt`，正文 `{"sessionId":"S","blocks":[{"type":"text","text":"你好"}],"meta":{"promptId":"p1"}}`。HTTP 200 和 `ok:true` 表示 Host 已受理。通过事件流接收输出、审批和最终结果。浏览器断开后回合继续运行。
4. 重连时读取 `status`，用 `roster` 和 `pendingRequests` 恢复当前会话的状态。调用 `session-resume` 或 `session-load`，再用 `session-updates` 获取历史。历史读取可与恢复并行。

会话 ID 对客户端和 Hub 都是不透明字符串。选中的默认运行时只影响创建。已有会话始终使用原驱动，Host 在名册、列表、工作区摘要和恢复结果中标明 `runtimeId`。同一设备的公开 `sessionId` 必须唯一，多个驱动同时认领时 Host 拒绝分派。旧响应缺少 `runtimeId` 时，客户端兼容历史 ID 格式。版本 10 的多运行时设备遇到未知归属时，客户端等恢复结果确认后再开启相应能力。

## HTTP 契约

请求和响应使用 JSON。客户端使用当前连接的身份凭据。`GET /api/status` 返回 `Status`，`GET /api/runtimes` 返回 `runtimes` 和 `defaultRuntimeId`。下表列出核心 POST 接口，路径均以 `/api/` 开头。成功响应含 `ok:true`。带 `result` 的旧扩展可能再包一层 `result`，客户端应按端点解析。

| 路径 | 主要请求字段 | 成功响应 |
| --- | --- | --- |
| `session` | `cwd`、可选 `runtimeId`、`runtimeModel`、`runtimeEffort`、`runtimeContextWindow` | `sessionId`、已知的 `runtimeId` 和 `cwd`，指定模型时可带 `models`、`warning` |
| `sessions` | 可选 `cwd`、`cursor`、`meta` | `sessions`、可选 `nextCursor` 和 `meta`。Host 索引行在首页合并 |
| `session-summaries/workspace-list` | `{}` | `result.all_sessions`，按目录分组 |
| `session-summaries/workspace-list-recent` | `limit` | `result` 为按最近活动时间倒序的摘要数组 |
| `session-load`、`session-resume` | `sessionId`、`cwd`、可选 `meta` | 前者在顶层返回状态，后者用 `result`。两者可带 `busy`、`runtimeId`、模型和模式 |
| `session-state` | `sessionId` | `session`，含 `busy`、`awaitingInput` 和派生状态 |
| `session-rename` | `sessionId`、`title` | `result` |
| `session-close`、`session-delete` | `sessionId` | `result`。关闭释放连接，删除移除会话索引。Host 导入的原生文件由所属工具管理 |
| `prompt` | `sessionId`、非空 `blocks`、可选 `messageId`、`meta` | 受理确认。文本块为 `type/text`，图片块为 `type/data/mimeType`，`data` 为 Base64 |
| `cancel` | `sessionId` | 取消请求已提交。以回合终态为准 |
| `session/activity` | `sessionId`，可附 `runtimeId`、`cwd` 核对目标 | `result` 包含任务、子代理、存活探测和条件性的游离提示。见[活动协议与验证记录](activity.md) |
| `task-output` | `sessionId`、`cwd`、`taskId` | `task` 为该会话的任务输出和终态 |
| `task-kill`、`subagent-cancel`、`terminal/background` | `sessionId` 和对应的 `taskId`、`subagentId` 或 `terminalId`。终止任务可传 `source` | `result` 保留原生回执，任务终止检查 `outcome` |
| `session/commands` | `sessionId`，可附 `runtimeId`、`cwd` 核对目标 | `result` 为当前会话公开命令数组，空目录返回 `[]` |
| `session/branch` | `sessionId`、`runtimeId`、`cwd`、`action`，`fork` 另带 `entryId` | `list` 返回 `result.messages`，`tree` 返回 `result.tree` 扁平预览和 `leafId`，`fork`、`clone` 返回新 `result.sessionId`。`fork` 返回 `includesTurn`，排除所选轮时另带 `text` |
| `session/rewind` | `sessionId`、`runtimeId`、`cwd`、`action`，按动作传 `entryId`、`mode` 和确认字段 | `list` 返回 `points`，`preview` 返回 `previewId` 和文件影响，`execute` 返回实际 `mode`、`targetPromptIndex`、可选 `promptText`、`revertedFiles` 及 `warning` |
| `session/compact` | `sessionId`、可选 `customInstructions` | `result` 为压缩结果；压缩期间和结束后通过 `auto_compact_*` 通知客户端 |
| `workspace/search` | `cwd`、可选 `sessionId`、`query`、可选 `limit` | `result.matches` 为工作区相对路径及匹配位置 |
| `workspace/git/status`、`workspace/git/diff` | `cwd`、可选 `sessionId`，diff 带 `path` 和 `staged` | 当前目录只读 Git 状态和单文件补丁 |
| `queue/status` | `sessionId` | `queue`，没有队列快照时为 `null` |
| `client-response` | 版本 10 的所有交互回传 `sessionId`、`requestId`、`receivedAt`、`interactionKind`，另带 `result` 或 `error` 之一 | `ok:true` 表示原连接写入成功 |
| `permission-response` | 兼容旧客户端的 `permissionMeta:true` 权限卡。相同身份字段及 `optionId`、`cancelled`、可选 `scope`、`followupMessage` | Host 转成标准应答，`ok:true` 表示原连接写入成功 |
| `runtime-models` | `runtimeId`、可选 `sessionId` | `models`，包含 `currentModelId`、`reasoningEffort`、`availableModels` |
| `set-model` | `sessionId`、`modelId`、可选 `runtimeId`、`reasoningEffort`、`contextWindow` | `models` 为生效目录，可选 `warning` 表示部分设置未生效 |
| `session-updates` | `sessionId`、`cwd`、分页参数 | `totalCount`、`hasMore`、`updates`、可选轮次目录和投影信息 |
| `session-info` | `sessionId` | `session`，含工作目录、Host、状态和模型 |
| `session/info` | `sessionId` | `result`，含当前模型、API、轮数和窗口 |
| `session/usage` | `sessionId` | `result`，含累计消耗、调用、费用和可选模型分项 |
| `session-stats` | `sessionId`、`cwd` | `stats`，含轮数、工具步数、时长、吞吐、命中率和窗口 |
| `git-info` | `cwd`、可选 `sessionId` | `branch`、`isWorktree`、`mainRepo` |
| `usage-report` | 可选 `cwd`、`sessionId`、`from`、`to`。指定会话时同时传 `cwd` | `result`，含会话数、总计、模型分项和数据覆盖区间 |

通用 Host 要求发送和取消时明确指定会话。只有原生后端可用时保留旧版活动会话回退。一个 Host 可注册多个普通驱动和至多一个接管旧 ID 的原生后端。首选运行时可用时优先选择，否则按注册顺序选择首个可用项。目录展示顺序按 ID 排序。

`commands`、`shell`、`modelPreference`、`compact`、`clone`、`fork`、`branchTree`、`queueEdit`、`queueClear` 分别控制运行时入口。`shell` 仅接受单一文本块，块的 `_meta.bash_command` 与 `text` 必须一致。

### 队列与运行中引导

`capabilityVersion >= 6` 时，每项操作都需运行时显式支持。`hostQueue` 标明 Host 托管普通待发消息。原生后端保有自己的身份、排队顺序、锁和生命周期。普通 `Peer` 也可通过 `Start` 和 `Dequeue` 自行消费忙时输入。Host 按实际会话归属校验能力，拒绝跨运行时或目录的请求。访客不能读取队列或写入。新客户端在设备握手完成、目录匹配且会话可写时开放相应入口。

| 操作 | 原生队列 | Host 托管 `followUp` | 已提交的 `steer` |
| --- | --- | --- | --- |
| 忙时 Enter | `followUp`，按原生偏好处理 | `followUp` 等待当前回合结束 | `steer` 注入当前回合 |
| Ctrl+L 新输入 | `interject` 走 `/api/interject`，只传正文 | 有 `steer` 时走 `prompt`，允许模型支持的图片 | 新 ID，原行保持只读 |
| 编辑、删除、排序 | `queueEdit`、`queueRemove`、`queueReorder` 独立授权 | 同名能力，编辑只改正文，保留块元信息和图片 | 固定在队首，不能单独改动 |
| 立即发送已有行 | `queueInterject`，由提供者决定交接 | `queueInterject`，忙时还需 `steer`，空闲时以原 ID 开始 | 禁止再次提升 |
| 清空 | `queueClear` 交给原生队列 | `queueClear` 清除待发消息 | 清除尚未送达的部分 |
| 锁定与释放 | `queueEditLock` 控制 `hold-edit`、`release-edit` | 无 | 无 |

`POST /api/prompt` 的 `meta.promptId` 与幂等键一致，单次引导带 `meta.streamingBehavior: "steer"`。只支持一种忙时行为时选用该行为，两种都支持时按设备与运行时保存偏好，`nativeFollowUpPreference` 使用原生设置。均未声明时保留草稿。Ctrl+Enter 先取消当前回合，确认原回合结束且视图仍匹配后才发新输入。托管队列在取消和失败时暂停。Host 只在运行时明确清退尚未送达的引导后，才可按能力转成普通待发消息。清空与实际送达交错时，按原先的 FIFO 身份关联 `session_interjection.interjectionId` 和实际送达的图片块。

`POST /api/queue/status` 与 `queue_changed` 使用相同快照，`queue: null` 表示尚无权威快照，`entries: []` 表示队列为空。`queueRevision` 在同一进程和会话内递增。切换设备、连接代次、运行时、会话或目录后重新对账。托管条目有 `behavior`、`version`、`imageCount` 和 `editable`，多正文块及命令行仅保留原内容。新回合先广播 `runningPromptId`，再发 `busy` 和输入回显。托管快照的 `settledPromptIds` 只保留最近 64 个已处理的身份。Host 内存队列随进程结束清除。

`queue/edit`、`queue/remove` 和 `queue/interject` 传 `sessionId`、`id` 和快照中的 `expectedVersion`，包括原生初始版本 0。两标签争用时，已生效或等待通知确认的版本返回 409。原生通知的 200 只确认写入，后续快照确认结果。`queue/reorder` 传完整 `ids`，`queue/clear` 作用于目标会话。所有写操作重试复用原 URI、原请求体和幂等键，所有者的直连与 Hub 路径共享幂等结果。交付未知先回读快照或核对历史，按 ID 对账，同文输入分别保留。明确拒绝才允许本地修改并手动发送。

旧 FE 可省略 `expectedVersion`，相应请求仅具备原先的并发保护。旧 Host 以显式能力为先，早期 Pi 用 `queueEdit` 表示一组行操作，旧 Grok 沿用原生队列和锁，旧版没有 `queueRevision` 时客户端依赖当前视图的通知与拉取次序。旧驱动通过 `HostQueue` 接口选择托管且省略 `hostQueue` 时，Host 在首次打开该驱动后补充目录能力。显式 `false` 始终优先。

#### 阶段 08A 验证范围

隔离 Chrome 的两个标签同时编辑 Pi 队列中同一版本的带图输入，分别得到 200 和 409。成功项保留原 ID 和图片，版本从 1 升至 2。真实 Pi CLI 向本机合成模型依次发送当前输入、引导、编辑后的带图输入和队尾输入，每项一次，两端最终队列均为空。丢弃队列通知及 HTTP 回执后，浏览器仅补读一次 `queue/status`，模型只收到一次该输入。清空和 Ctrl+Enter 取消后发送也按实际送达次数核对。真实 Grok CLI 的加锁、编辑和释放各成功一次，版本从 0 升至 1，模型收到更新后的正文。

### Slash 命令目录

直连 `hello`、`status`、`runtimes` 和 Hub 转发使用相同的运行时能力表。`capabilityVersion` 从 1 起约定 Compact，从 2 起约定模型，从 3 起独立约定 `commands` 和 `grokExtensions`，从 4 起约定统计与提供者额度，从 5 起约定复制、分叉边界、树、各回退模式及带历史的工作树，从 6 起约定队列所有权与各项队列操作，从 7 起约定 `clientResponse`，从 8 起约定[后台活动读写能力](activity.md)，从 9 起约定[具名私有扩展、目标和输入能力](private-extensions.md)，从 10 起使用统一交互应答和按提供者划分的扩展路径。达到各自版本时缺键关闭，所有版本都优先采用显式布尔值。握手未完成、名册与设备不匹配、运行时不可用或访客身份下禁止发现。旧 Host 已声明 `commands:true` 时仍走会话接口。版本低于 3 的 Grok 缺键时沿用原生扩展、`commands_update` 和具名列表接口。旧 FE 可继续只传 `sessionId`，并读取原有命令数组和通知的 `input.hint`。

历史定位取自 `list`、`tree` 或历史信封可选的 `branchEntryId`。`forkIncludesTurn` 控制选中回合的归属，`forkCommandClones` 保留已有 `/fork` 命令语义。`rewindConversation`、`rewindFiles`、`rewindAll` 独立协商。详见[分支与回退的语义矩阵、请求示例及兼容规则](branches.md)。

| 来源 | 可用条件 | 参数与执行通道 |
| --- | --- | --- |
| FE 注册的界面动作 | 当前角色允许，涉及会话时需有目标 | `/help`、`/settings`、`/theme [名称]` 等由本地处理器打开面板或更新偏好 |
| 已注册的标准动作 | 对应模型、压缩、工作区、会话或分支能力可用 | `/model [模型]`、`/effort 档位`、`/compact [说明]`、`/search [文本]` 等复用相应动作和 API |
| 运行时命令、提示模板、具名工作流 | 当前会话声明 `commands` | 按 `invocation` 加用户参数走 `prompt`，忙时走已有队列 |
| 技能 | 运行时公开且允许用户调用，停用项只提示 | Pi 使用 `/skill:名称`，Grok 使用公告拼写，冲突时使用提供者的限定名 |
| 会话目标 | `host.goal` 允许查询，`host.goal.manage` 另允许修改 | 版本 10 起按会话所属驱动调用 `/api/host/goal/{status,set,pause,resume,clear}` |
| Grok 特有操作及管理面板 | 版本 9 起逐项检查 `grok.*` 及管理权限，旧版按 `grokExtensions` 协商，涉及会话时需有目标 | `/workflow` 启动走原生文本，`runs` 和运行控制走现有面板及操作，`/loop` 保留原生间隔和提示。`/workflows`、`/skills`、`/hooks`、`/plugins` 按标签读取管理接口 |

`POST /api/session/commands` 缺少 `sessionId` 返回 400，未知会话或 `runtimeId`、`cwd` 不匹配返回 404，读期间目标改变返回 409，缺能力返回 422。Host 使用名册中的实际归属和工作目录。`result` 每项包含 `name`，可带 `description`、`source`、稳定 `id`、`aliases`、`argHint`、`invocation`、`qualifiedName`、`scope` 和 `enabled`。名称和别名是单个词，`invocation` 是含 `/` 的单个调用词，缺省为 `/` 加 `name`。脚本、文件路径、内部配置及自定义执行目标留在提供者侧。

FE 先按角色、能力和会话状态筛选。已注册的本地处理器及其别名优先，隐藏的操作名保留。独立声明原生 `/workflow` 或 `/loop` 的普通驱动按文本调用。运行时条目按目录顺序占用名称和别名，最后合并技能。比较忽略大小写，同名或冲突的技能使用提供者给出的唯一限定名。停用项可检索、禁止执行。未知命令按普通文本发送，`\/` 和行首空白可显式发送原文。

命令和管理列表按设备、连接代次、运行时、会话代次和工作目录隔离。首次使用时读取，同范围并发请求合并。`commands_update` 只接受当前会话的实时公告，最新公告替换可用项，完整读取补齐停用技能，历史回放跳过。插件变更、技能开关、重连及手动刷新使相关目录失效。技能开关按 Grok 的裸名生效，同名技能共同启停。`skills/toggle` 和 `hooks/action` 重试复用原 URI、正文和幂等键，结果未知先回读对应列表。访客无法读取命令目录、接收目录通知或写入。

### 设备工作区 v1

直连 `hello`、`GET /api/status` 和 `GET /api/runtimes` 在顶层返回相同的 `workspace`，见 `wire/session/workspace.go`。Hub 的注册表 `hello` 用于选择设备，客户端在选定设备或恢复连接后读取该设备的 `status`。工作区版本独立于运行时 `capabilityVersion`，后者的版本 1 只约定 Compact。

```json
{"workspace":{"version":1,"dirs":true,"mkdir":true,"pathSearch":true,"contentSearch":true,"gitRead":true,"gitWrite":true,"gitSync":true,"worktree":true}}
```

版本 1 仅启用值为 `true` 的字段。设备握手未完成、目录所属设备失配或声明不支持时关闭相关入口。仅在当前设备完成握手且省略整个 `workspace` 时，旧协议沿用运行时 `fileSearch` 和 `gitDiff`，显式 `false` 优先。旧 Grok 使用原生搜索、Git 和工作树接口，旧普通驱动使用已声明的路径搜索、只读状态和单文件预览。旧 Host 的 `git/log` 可展示基础历史，图谱父边、分页、范围查询和精确按块暂存依赖新 Host。旧 FE 可继续使用原有具名接口。

路径均相对 `POST /api/`。工作区接口面向已获设备访问权的所有者，受 Host 进程的文件权限限制。访客仅能读取白名单会话的 `git-info`，Hub 固定 `sessionId` 和 `cwd`，成功响应仅含 `ok`、`sessionId`、`branch`、`isWorktree`。其他工作区接口对访客返回 403。

| 操作 | 执行者 | 规范路径 | 旧入口 | 授权和范围 |
| --- | --- | --- | --- | --- |
| 浏览目录、创建单层目录 | Host 文件系统 | `local/dirs`、`local/mkdir` | 同路径 | 分别需 `dirs`、`mkdir`，沿用设备原生路径和主目录语义 |
| `@` 路径补全 | Host | `workspace/search` | 同路径或 `search/fuzzy/{open,change,close}` | `pathSearch`，运行时可用 `fileReferences:false` 关闭输入框引用 |
| `/search` 正文检索 | Host | `workspace/content` | `search/content` | `contentSearch`，独立于路径补全 |
| 状态栏分支、工作树 | Host Git | `git-info` | 同路径 | `gitRead`，访客用上述投影 |
| 状态、工作区及暂存区预览 | Host Git | `workspace/git/{status,diff}` | 同路径或 `git/{status,diffs,files}` | `gitRead`，单文件 `path`，`staged` 区分索引和工作区 |
| 提交比较、文件内容、分支列表 | Host Git | `workspace/git/{diffs,files,branches}` | `git/{diffs,files,branches}` | `gitRead`，新面板直接展示 `diff` 的未跟踪内容，`files` 供按需读取 |
| 暂存、取消暂存、丢弃 | Host Git | `workspace/git/{stage,unstage,discard}` | `git/{stage,unstage,discard}` | `gitWrite`，显式 `paths`，丢弃只接受一项，未跟踪需 `includeUntracked:true` 并复查 |
| 按块暂存 | Host Git | `workspace/git/stage-hunk` | `git/stage-content` | `gitWrite`，传 `path`、完整预览 `patch` 和 `hunk` 头 |
| 提交、切换分支、保存 stash | Host Git | `workspace/git/{commit,checkout,stash}` | `git/{commit,checkout,stash}` | `gitWrite`，仓库根目录。提交与推送分别执行 |
| 空态首发新建普通工作树 | Host Git | `workspace/git/worktree/create` | `git/worktree/create`，旧探针 `git/repo-root` | `worktree`，已有提交的仓库根目录，返回 `worktreePath`、`branch` |
| `/fork --worktree` 带历史派生 | 提供者 `WorktreeResumer` | `git/worktree/resume-session` | 同路径 | `gitWrite`、`worktree` 和运行时 `worktreeResume`，核对 `sessionId`、`runtimeId` 及 `sourceCwd`，兼容旧客户端活动会话 |
| 原生维护及高级封装 | Grok 原生后端 | `git/worktree/{remove,apply,list,show,create-from-worktree,create-from-worktree-sync,gc,db/*}`、`git/{checkout-commit,checkout-session-head,current-commit}`、`pr/status`、`fs/*` | 同路径 | 需要原生扩展。常规面板无需调用，原生注册、历史及恢复由提供者管理 |

#### 11 个原有本机 Git 端点

下表端点全部由 Host 的 `registerGitRoutes` 注册，使用本机 Git，保留原 URI 和顶层 `ok`、`error`、`output` 或查询字段。均已移出 Grok 扩展注册组。

| 操作 | 原入口与现行路径 | 授权 | 参数与结果 |
| --- | --- | --- | --- |
| 初始化 | `git/init` | `gitWrite` | 选定的非仓库目录，状态返回 `canInit` |
| 推送 | `git/push` | `gitSync` | 默认 `origin HEAD`，支持 `setUpstream`，`force` 使用 `--force-with-lease` |
| 拉取 | `git/pull` | `gitSync` | 默认仅快进，可显式 `rebase` |
| 获取 | `git/fetch` | `gitSync` | 可显式 `prune`，仅用户触发 |
| 合并、变基、冲突状态 | `git/state` | `gitRead` | `state`，冲突路径相对当前目录 |
| 提交图及未推送列表 | `git/log` | `gitRead` | `commits`、`hasMore`，旧 FE 曾用 `shell` 拼接命令 |
| stash 列表 | `git/stash/list` | `gitRead` | `stashes` 含 `index`、`ref`、`hash`、`date`、`message` |
| 应用 stash | `git/stash/pop` | `gitWrite` | 数字字符串或 `stash@{N}` |
| 删除 stash | `git/stash/drop` | `gitWrite` | 同上，面板二次确认 |
| 创建分支 | `git/branch/create` | `gitWrite` | `branch`，可显式 `checkout` |
| 删除分支 | `git/branch/delete` | `gitWrite` | `branch`，默认安全删除，`force` 需显式传入 |

#### 工作区参数及边界

- `workspace/*` 使用 `{ok,result}`。会话操作同时传原始 `sessionId` 与对应的绝对 `cwd`，空态只传用户所选目录。Host 通过会话归属查目录，解析符号链接，排除文件系统根和 `.git` 元数据。文件路径以 `/` 分隔，相对所选目录。子目录只允许文件级改动，整库写入、同步、普通工作树创建要求实际工作树根目录。
- 两类搜索接受 `query` 和可选 `limit`，使用 Git 可见文件或有界目录遍历，遵循忽略规则。匹配位置按 UTF-16 计，路径最多 50 项。正文按大小写不敏感的字面量搜索，每行取首处，行号从 1 开始，最多 200 行，单文件 2 MiB、总读取预算 64 MiB、单行 4096 字节，返回 `files`、`totalFiles`、`totalMatches`、`truncated`。
- `status` 返回实际 `root`、`subdirectory`、`commit`、`branch`、`hasOrigin`、本地跟踪信息和两组变更。未提交仓库省略 `commit`。重命名按删除和新增呈现，最多 1000 项。单文件预览限制 256 KiB 和 1000 行。按块暂存会重新生成并核对完整补丁，只把所选修改块应用到索引，过期返回 409。二进制、截断和模式变更禁止部分写入。
- `git/log` 支持 `branch` 或优先的 `range`（`A..B`、`A...B`），`skip` 从 0 起，`maxCount` 默认 30、上限 500。`timestamp` 为作者时间的 Unix 秒，`date` 为 ISO 8601。`parents` 按 Git 顺序保留所有父提交，`refs` 是装饰文本，`message` 是标题，`body` 保留多行正文。无提交返回空数组。`diffs` 传 `from`、`to` 和可选 `paths`，面板比较首父，根提交用 `from:"empty"`。`files` 传 `paths` 和 `version`（`working`、`index` 或提交），最多 32 项、合计 2 MiB。
- 通过参数数组和字面路径调用 Git。路径搜索限 1.5 秒、正文 5 秒、状态和单文件预览 4 秒、其他 Git 查询 15 秒、写入与同步 60 秒。历史输出限 4 MiB，提交比较每次输出限 2 MiB，写入回执限 64 KiB。面板仅向已配置的 `origin` 同步，API 可指定已有远端名。只读请求关闭 Git 可选锁和传输。
- 普通工作树使用独立分支和同级新目录，分别复制索引和工作区补丁（各限 8 MiB），再复制可见的未跟踪普通文件（总计 16 MiB）。复制失败时报告已建路径供核对，保留源目录改动。带历史派生由提供者注册并恢复，客户端按回执的 `sessionId` 和 `effectiveCwd` 打开新会话。
- 写入使用 `Idempotency-Key`，同一操作重试复用 URI、原始正文与键。结果未知时先核对目录、工作树、索引或历史。客户端在设备、连接代次、运行时、会话或所选目录切换时丢弃旧响应。打开面板、手动刷新、写入结束和 Git 变化事件均重新读状态及选中预览，HEAD 相同也会刷新。

### 模型目录与选择

运行时 `capabilityVersion` 从 2 起约定五个布尔键。`modelCatalog` 表示能读已有会话目录，`modelPreview` 表示无需会话即可预览，`modelSwitch` 表示能修改目标会话，`reasoningEffort` 允许在模型列出的档位中选择，`modelPreference` 允许浏览器为该设备和运行时保存新会话偏好。只读目录可独立声明。直连 `hello`、`status` 和 `runtimes` 共用同一目录。Hub 选定设备后读取其 `status`。访客无法调用模型目录、会话创建、切换和原生配置接口。

版本 2 起缺键关闭对应能力。显式 `false` 在所有版本优先。无版本或版本 1 的普通驱动沿用 `modelSwitch` 判断会话目录可读性，预览和偏好仍需声明。旧 Grok 读取 ACP 快照，空态选择在创建后用返回的会话 ID 补发。握手未完成、名册属于另一台设备、运行时不可用时禁用操作。Compact 从版本 1 起独立解释。

| 操作 | 读取来源 | 写入范围 | 最终确认方式 |
| --- | --- | --- | --- |
| 打开菜单、Slash 参数补全 | `runtime-models`，空态仅传 `runtimeId`，已有会话附 `sessionId` | 仅当前视图缓存 | 目录返回，空数组表示已读且无选项 |
| 菜单、`/model`、`/effort` | 目标会话目录和当前模型 ID | `set-model` 指定的 `sessionId` | 响应 `models`，若事件先到或旧响应缺值则回读目录，旧 ACP 使用事件与原子写回执 |
| 空态选择与首发 | 预览和浏览器偏好 | 先存单次选择，再通过 `session` 应用到新 ID | 核对模型、显式档位和窗口，出现警告或确认失败时暂停首发 |
| 设为新对话默认、恢复默认 | 浏览器既有 `capri.runtime` 运行时选择及模型偏好 | 浏览器按 `hostId` 和 `runtimeId` 分区 | 确认生效后保存，空态在创建后确认。恢复时删除本地偏好，已移除的选项在预览时失效 |
| 写入原生默认、修改自定义模型、过滤规则 | `settings`、`custom-models`、`model-filters` 和提供者目录 | 显式配置入口写设备的原生配置 | `set-default-model` 省略 `sessionId`，`custom-model`、`custom-model-delete`、`set-model-filters` 写完读回配置并刷新目录。`reloaded:false` 表示已保存但热加载失败 |

`ModelCatalog` 保留 `currentModelId`、`reasoningEffort` 和 `availableModels`。`modelId` 是完整且不透明的提供者标识，同名时显示并提交完整 ID。`available:false` 禁止选择。目录中的条目默认可选。`supportsReasoning:false` 清空旧档位，`reasoningEfforts` 为规范值，`effortOptions` 保留别名、标签和默认标记。`contextWindow` 为容量，`contextWindows` 为可选窗口，`contextWindowSelection` 为会话选择，单位均为 token。目录顶层 `supportsImages` 表示当前握手结果，行上的 `supportsImages:false` 可进一步限制输入。未知布尔值或容量省略，未知当前值用空串。`description`、`agentType`、`defaultEffort` 可选。

`set-model` 缺目标返回 400，归属不匹配返回 404，忙碌或压缩中返回 409，无能力或条目禁用返回 422。模型已切换但档位失败时返回 `ok:true`、`warning` 和回读值。原生会话已创建后选择失败也保留 ID 和警告。旧客户端仍可在 `set-default-model` 附 `sessionId` 执行兼容双动作。写入重试复用 URI、正文和 `Idempotency-Key`，直连与 Hub 所有者通路共享结果。结果未知先核对目录或会话名册。客户端合并同作用域并发读取，切设备、重连、切运行时、切目录或切会话后丢弃旧响应。

### 手动压缩

`hello`、`GET /api/status` 和 `GET /api/runtimes` 的运行时条目带 `capabilityVersion`。从版本 1 起，`capabilities.compact` 显式声明标准压缩能力。客户端仅在目标运行时可用且声明为 `true` 时展示动作。显式 `false` 在所有版本均生效。仅对已完成握手、缺少版本和 `compact` 声明的旧 Grok 使用 `POST /api/compact {sessionId, note?}`。该兼容入口允许省略会话 ID，沿用原生活动会话。

标准请求示例

```http
POST /api/session/compact
Content-Type: application/json
Idempotency-Key: compact-8a73d43b

{"sessionId":"…","customInstructions":"保留未完成的任务"}
```

Host 按会话归属执行。受理后发布 `auto_compact_started`，名册和加载响应带 `busy: true`、`compacting: true`。压缩独立于提问回合，可用 `POST /api/cancel` 指定同一 `sessionId` 请求取消。终态为 `auto_compact_completed`、`auto_compact_failed`、`auto_compact_cancelled` 之一。手动事件统一带 `update.reason: "manual"`。成功时在终态前发布一次 `usage`，未知的占用量为 `null`。客户端收到实时完成事件后刷新会话统计，历史回放只恢复展示。

HTTP 同步等待执行结果，成功返回 `{"ok":true,"result":{…}}`。HTTP 和事件流的到达顺序可变。缺少会话 ID 或请求体无效返回 400，未知会话返回 404，忙碌、并发压缩或已取消返回 409，缺少能力返回 422。沿用 Capri 的上游错误约定，原生 JSON-RPC 拒绝可返回 200 和 `ok:false`，上游传输失败返回 502。访客无写权限。客户端断开后 Host 继续处理已提交的操作。重试沿用相同 URI、请求体和幂等键，所有者在直连和 Hub 中继间切换时共享幂等结果。

### 运行时扩展接口与兼容

- 版本 10 起私有操作使用 `/api/extensions/{runtimeId}/{action}`，如 `POST /api/extensions/grok/memory/list` 和 `POST /api/extensions/grok/recap`。Host 只接受已注册的操作，按会话的实际归属校验授权。`wire/session/provider.go` 列出旧路径和新路径的映射，同一写操作沿用同一个幂等键。
- 版本 9 起 `wire/session/extensions.go` 定义各项能力与依赖。`grokExtensions:false` 关闭 Grok 扩展组。版本 10 的 `host.goal` 由各驱动独立声明，读写都传 `sessionId`。旧客户端可继续使用 `/api/goal/*`。见[能力归属、兼容与调用清单](private-extensions.md)。
- 跨运行时的 Host 状态使用 `POST /api/session-state`，Grok 原生状态使用 `POST /api/extensions/grok/session/state`。`POST /api/xai-call` 仅兼容 `x.ai/session/state` 及其单下划线前缀形式。请提供 `params.sessionId` 和 `params.cwd`。
- FE v0.4.0 及更早版本的 `!` 命令依赖已退役的独立终端接口。使用此功能时请升级到 v0.4.1 或更高版本。自建客户端通过 `POST /api/prompt` 发送带 `_meta.bash_command` 的文本块，运行中的命令仍可调用 `POST /api/terminal/background` 转入后台。
- 模型目录和选择分别使用 `POST /api/runtime-models`、`POST /api/set-model`。`POST /api/subagent/message` 保留路径，当前驱动缺少投递能力，返回 422。
- 历史回放使用 `POST /api/session-updates`。已安装插件从 `GET /api/extensions/grok/plugins` 的 `plugins` 读取。插件安装、Grok 登录、密钥与订阅管理交给运行时原生工具。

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

#### 交互协商与时序

直连 `hello`、`status`、`runtimes` 与 Hub 转发的运行时目录共同使用 `capabilityVersion`。版本 7 起由 `clientResponse:true` 开启当前设备、当前会话的交互应答。显式 `false` 始终关闭，版本 7 以前缺键时沿用已握手的旧应答接口。握手未完成、设备或目录过期、运行时不可用、会话未锚定和访客视图都隐藏交互入口。`permissions` 表示该运行时提供工具审批策略，`interactiveQuestions` 描述原生提问能力。Pi 未安装审批扩展时，普通 `ctx.ui.confirm` 仍可应答。

1. 驱动通过 `Sink.Ask(Interaction, reply)` 给出选项、文本限制和原连接回调。可提供在该连接内唯一的 `NativeID`，重复投递在连接换代前只处理一次。原生后端直接关联其 JSON-RPC ID、会话和原进程的写端。浏览器只使用 Host 分配的不透明 `requestId`。
2. Host 在待答表登记后发布 `client_request`。实时事件和 `pendingRequests` 快照共用 `PendingReq`，包含 `sessionId`、`requestId`、`interactionKind`、`receivedAt`、可选 `deadlineAt`、`params` 及兼容用 `method`。时间均为 Unix 毫秒，重连保留原起点和截止时间。普通请求默认 15 分钟，最长 24 小时。原生权限默认 15 分钟，Grok 提问沿用 `[toolset.ask_user_question]`，默认 30 分钟。关闭超时后，类型化请求的截止时间为空或零。
3. FE 按设备、连接代次、运行时、会话和工作目录核对结果。实时、重连和状态快照沿用同一组卡片。客户端跳过过期和已解决的请求，补拉事件通过 `status` 对账。历史回放只展示记录。未知类型显示错误或由驱动安全取消。
4. Host 按实际归属和创建时间定位请求，校验选项和载荷后原子认领。多标签、取消、计时器和退出共享结算路径。移除待答项、更新 `awaitingInput`、广播 `client_request_resolved` 后才对原连接写一次。原进程退出时直接撤销待答项。写失败也终止认领，托管回合失败时保留后续普通待发。客户端断线期间仍可由其他标签应答。
5. 成功返回 HTTP 200 和 `ok:true`。非法载荷或错误端点返回 400 并保留原请求，错误归属、旧时间戳、过期或重复认领返回 404，缺能力返回 422，原连接写入失败返回 502。重试复用 URI、请求体与 `Idempotency-Key`，载荷改变时换键。回执丢失或不完整时先查询 `status`，只有仍待答的同一请求才可手动重试。

#### 载荷与兼容

- 版本 10 的所有卡片走 `POST /api/client-response`，按原请求回传四个身份字段。例如 `{"sessionId":"S","requestId":"R","receivedAt":1700000000000,"interactionKind":"permission","result":{"outcome":"accepted","optionId":"once"}}`。权限卡可在 `result` 中附带 `scope` 和 `followupMessage`。输入可用 `value` 传空串、缩进和尾换行。取消使用 `result.outcome="cancelled"`，协议错误使用独立的 `error`。
- 旧 FE 可省略新增身份字段。只有唯一待答项能按 ID 兼容匹配，`dialog_` 前缀不参与路由。普通卡片保留 `x.ai/ask_user_question` 和原有 `params.questions`、`allowInput`、`prefill`、`multiline`、`interactionKind`、`deadlineAt`。旧 `answers[题干]` 可按唯一文案匹配，重名选项必须使用 ID。`Other` 配合 `annotations[题干].notes` 表示自由输入。
- 原生 `question` 和 `questions` 按每题的 `multiSelect` 校验 `answers` 数组及 `annotations`，计划访谈保留 `skip_interview`、`chat_about_this` 和 `partial_answers`。`plan`、`diff_review`、`folder_trust` 和 `mcp_elicit` 保留专用卡片、原生结果和反馈字段。
- 对接旧 Host 时，`permissionMeta:true` 的权限仍使用 `POST /api/permission-response`。旧协议按 `session/request_permission` 识别。Host 按原始 `optionId` 精确匹配，`allow-once` 与 `enable-always-approve` 即使同为 `allow_once` 也各自独立。选择全局模式时，其他待答卡仍需用户决定。`allow-always-command` 接收非空 `commandParts` 及 `isGlob`，通配模式只接受一个模式。`allow-always-mcp` 校验 `scope.kind` 以及选项元数据中匹配的 `tool_name` 或 `server_prefix`。拒绝并跟进时使用 `reject_once` 和 `_meta.followup_message`，缺少唯一拒绝目标则取消。
- Hub 对访客只发布授权会话的状态刷新信号，`pendingInput` 仅含最早待答类型、数量和收到时间。未知类型记为 `other`。完整历史、轻量历史和单行详情去除私有交互及工具问答载荷，保留分页与序号。Host 仅在轻量投影副本上标记 `privateInteraction`，旧数据通过工具元数据及输入输出标签识别。访客调用应答、队列和原始补拉接口返回 403。

#### 阶段 08B 验证范围

隔离 Host、Hub 和 Chrome 使用真实 Pi、Grok CLI 与临时会话。Pi 有无工具审批扩展分别验证工具调用和 UI 确认，多行编辑覆盖空串、缩进、预填和尾换行。审批时已有两条待发，同意、拒绝、超时和断线重连四组共 12 条输入依次各送达一次，结束后 `busy=false`、`awaitingInput=false`。两标签反向应答得到 200 和 404，仅写入一次，两个标签都清卡。丢失 HTTP 回执后只补一次状态查询。Grok 验证原始权限 ID、多题单选加多选、原生分叉及文件回退冲突。访客在待答、结算、刷新时通过 HTTP、WS、轻量与完整历史和详情均只看到允许的摘要，所有者历史保留原文。最小驱动和 RPC 驱动分别使用内存夹具及真实管道子进程验证应答归属、载荷和次数。

### 历史与统计

`turnIndex=N` 获取末尾 N 个用户回合，优先于 `offset/limit`。负 `offset` 从末尾计算。`promptStarts` 和 `promptPreviews` 按轮次对应，归一化历史按 `msgSeq` 排序。`detail=meta` 省略 `updates`。`lite` 生效时返回 `projected` 和 `omittedBytes`，缺少标记时按完整历史处理。原生后端可额外支持 `stream`、`chunkSize` 和侧问记录。

实现 `NativeHistory` 的驱动负责保存对话。Pi 回放、统计和分支直接读取原生 JSONL。回合开始时 Host 记录原生文件长度，重连时读取该位置之前的历史，再拼接内存里的当前回合。回合结束后以 Pi 已保存的内容为准。`HistorySource.Limit` 只约束单次读取，零值表示读取完整文件。读取已回收会话的历史或统计无需启动 Agent。

`CAPRI_HOME/sessions` 保存会话索引和隐藏标记。Pi 的首条提问预览仅用于内存展示，已落盘会话的标题从原生文件恢复。旧版 Pi 索引里的 `nativeBytes` 和本地 JSONL 增量在回放时忽略。缺少原生历史接口的托管驱动继续使用 Host 的 JSONL 记录。

#### 统计能力与读数边界

`capabilityVersion >= 4` 时，`sessionInfo`、`sessionStats`、`contextUsage`、`sessionUsage` 和 `billing` 缺键即关闭。显式 `false` 在所有版本生效。已完成握手的旧 Host 缺键时沿用基础会话信息和统计，旧原生后端还支持上下文和会话用量。`billing` 在任何版本都需要显式 `true`，版本 9 起还需 `grok.billing:true`。握手未完成、目录与所选设备不匹配、运行时不可用时暂停相关读取。旧 FE 可忽略新增字段。传输协议和事件类型表沿用原版本。

| 读数 | 来源和单位 | 合并方式 |
| --- | --- | --- |
| 当前窗口 | `usage.used/size`、`session_status.context_window`、`stats.context`、`session/info.context`，单位 token | 当前分支快照覆盖旧值。`used:null` 表示待更新，`used:0` 是真实零。压缩成功后丢弃先前占用。`tokens_after` 可能是估算值 |
| 会话统计 | `session-stats` 含用户轮数、工具步数、耗时毫秒、吞吐 token/s、会话 token 和可用的美元 `costUsd` | `NativeStats` 按历史聚合，`LiveStats` 以累计快照替换对应字段。原生 Bridge 的历史统计按当前保留的回合计算 |
| 会话用量 | `session/usage` 的累计 `modelCalls`、`turns` 或原生 `numTurns`、`modelUsage`、`costUsdTicks` | 一次提问可触发多次模型调用。总量与分项口径不同步时省略分项。1 美元为 10¹⁰ ticks。缺失费用为未知，估算带 `costEstimated`，部分费用带 `costIsPartial` |
| 设备报表 | `usage-report` 读取可归属的历史消耗，按模型和闭区间 `[from,to]` 汇总，接受 Unix 秒或毫秒，输出秒 | 以实际消耗计入已回退的分支。`coverageFrom/To` 为命中记录的起止时间。缺来源、读取失败或已知缺项可标 `usageIsIncomplete`，客户端不推断保留期限 |
| 提供者额度 | 私有 `POST /api/billing`，新 FE 明确传 `sessionId`，余额 `prepaidBalance.val` 为美分 | Host 核对原生提供者和会话归属。旧调用可省略会话，沿用提供者默认会话。失败单独处理 |
| 设备性能 | `GET /api/host/performance` 的 Host CPU、内存、进程与 RSS | 仅由可见性能面板拉取。统计接口不启动系统采样 |

`UsageDelta` 表示一次调用消耗。`inputTokens` 包含缓存读和写，`outputTokens` 包含 `reasoningTokens`，总计不重复加分项。命中率按汇总后的缓存读除以汇总输入，限制在 0 到 1。缺模型归 `unknown`。Bridge 将 `turn_completed` 和 `response_completed` 上的 usage 视为每轮累计，同一个会话和 prompt 只取首条有效用量。无 prompt 标识时按文件内用量序号区分，台账 v2 保存该序号，v1 按原记录顺序恢复并重新索引可读源文件。已删除且无标识的历史只能沿用现存记录。

托管会话从 `usageSeq:0` 起步，只为带调用增量的实时 `usage` 递增，`modelId` 指示归属。统计快照可带 `stats.usageSeq`，表示已覆盖的最后一次调用。Host 读取期间跨越调用、原生文件或在线 RPC 在运行中可能领先事件流时省略该边界。序号仅在同一 Host 进程和会话内有效。FE 按设备、连接代次、运行时、会话切换代次和工作目录隔离，只把与快照连续的调用加入累计。历史 `msgSeq`、旧 Host 的整轮 usage 和仅有窗口的通知均不推进累计。重连后重新取基准，缺号时等待校正。完整刷新策略和实验见[阶段 06 请求回放](metrics-replay.md)。

## 接入一个驱动

实现 `Driver.Info` 和 `Driver.Open`，在 `cmd/capri-host/main.go` 的 `runtime.New` 调用中注册。`Info` 返回稳定唯一的 ID、名称、可用性和能力表。Host 补充 `sessionInfo` 和 `sessionStats`。`images`、`permissions`、`interactiveQuestions`、`steer`、`followUp`、`modelSwitch`、`reasoningEffort`、`modelPreview`、`contextUsage`、`sessionUsage` 按实际能力声明。

`Open` 读取 `OpenOptions`，返回 `Peer` 和 `OpenResult`。创建成功后回传原生 ID，恢复时校验身份并遵守 `RequireFile`。若无法恢复所需文件，返回错误。Host 负责持久化并保留既有统计字段。`Peer` 实现 `Start`、`Cancel`、`Close` 和 `Done`。`Start` 的上下文限制受理时间，长回合在受理后独立运行。每次打开获得独立的 `Sink`，能识别归属时在事件里带上 Capri 的 `TurnID`。Host 丢弃已退出连接和旧回合的迟到事件。

| 可选实现 | 所属对象 | 用途 |
| --- | --- | --- |
| `ModelPreviewer` | Driver | 不打开目标会话即可查询模型目录 |
| `Models` | Peer | 查询和选择该会话的模型、思考强度 |
| `Commands` | Peer | 返回会话可用的原生命令、提示模板和技能元数据 |
| `NativeHistory` | Driver | 发现原生会话并按需将原生历史转换为会话事件 |
| `NativeMetadata` | Driver | 从已知原生文件恢复会话标题和更新时间 |
| `NativeStats` | Driver | 按原生来源与时间窗聚合 |
| `LiveStats` | Peer | 用在线累计快照刷新统计 |
| `SessionStore` | Driver | 自管会话目录、历史、连接和事件，供 Host 借用已连接的 Peer |
| `SessionIDMatcher` | 自管目录的 Driver | 识别尚未加载的原生历史 ID |
| `SessionExtensions` | Driver | 注册会话私有操作的相对路径 `Name`、能力键 `Capability`、空闲要求 `Idle` 和执行函数 `Run` |
| `Goals` | Driver | 为会话提供 `host.goal` 和 `host.goal.manage`，使用公开会话 ID |

一个 Host 可同时注册多个 `protocol.SessionStore`。单个自管目录的分页游标原样透传，多个目录用组合游标分别续读。至多一个 `protocol.LegacySessions` 负责旧版未标明来源的历史 ID。Grok 由 `internal/adapters/grok` 注册，自主管理原生会话、队列、审批和历史，直接向同一事件总线发布终态。

`protocol.SessionExtensions` 的能力键以驱动 ID 开头，例如 `example.notes.manage`。Host 核对会话、运行时、工作目录、授权和空闲要求，将解析出的 `HistorySource` 与操作参数分别交给 `Run`。Grok 的记忆操作和回顾已使用这个接口，其他 Grok 管理操作由 `server.GrokAPI` 适配。可参考[独立驱动的扩展和目标测试](../internal/server/session_extensions_test.go)。

## 验证入口

`internal/server/runtime_protocol_test.go` 使用只实现六个必需方法的驱动验证创建、发送、审批、工作区、历史和统计，并用模拟 Grok 验证混合路由。`internal/adapters/rpc/pool_test.go` 使用子进程验证 Codex 和 DSH 的原生协议恢复。`internal/runtime/manager_test.go` 覆盖旧索引、并发创建、回合归属、重连、审批超时和队列。

在 Host、Hub、Hub 的 `wire` 子模块中分别运行 `go test ./...`。在 Host 仓库执行 `CAPRI_E2E_HUB=/path/to/acp-hub go test -tags e2e ./internal/hub -run TestE2EHubBinary -count=1` 可验证真实 Hub 二进制与 Host 客户端之间的 QUIC 和 WebSocket 中继。
