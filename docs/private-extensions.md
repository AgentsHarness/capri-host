# 私有扩展、输入能力与调用审计

## 用户入口与能力归属

在「设置 → 高级 → Grok 高级功能」打开代理、人格、记忆和目标。`/agents`、`/personas`、`/memory`、`/dream`、`/flush`、`/remember`、`/goal` 在默认 `/` 列表和 `/help` 中收起。输入部分命令名可搜索，完整命令可直接执行。无权限时保留这些命令名，避免误作普通提问发出。运行中的目标和待答卡仍在会话中显示。

| 归属 | 声明与依赖 | 使用位置和行为 |
| --- | --- | --- |
| Host 工作区 | 独立的 `workspace.version` 和各读写键 | 目录、路径、内容搜索、Git 与工作树。会话历史恢复再检查 `worktreeResume`。详见[设备工作区](capri-protocol.md#设备工作区-v1) |
| 标准驱动 | `compact`、模型、`commands`、统计、分支与回退、队列、`clientResponse`、活动分别协商 | 沿用模型选择器、命令目录、输入框、历史、交互卡和后台任务面板，驱动负责原生 ID 与生命周期 |
| 标准输入 | `images`、`imageHandshake`、`shell`、`queueShell`、`literalSlashBlock`、`literalSlashPadding` | 图片、`!` 模式、忙时命令和字面斜杠分别判断。Host 在发送或排队前复核图片与 shell |
| Host 目标引擎 | `host.goal`、`host.goal.manage` | 高级区域填目标与独立 Token 预算，或 `/goal 完成检查 --budget 12345`。`/goal status`、`/goal pause`、`/goal resume`、`/goal clear` 查看、暂停、恢复和停止。引擎在 `internal/acp/goal.go`，用原生会话发送后续 prompt，按 usage 尽力估算预算。当前仅有原生 Bridge 绑定 |
| Grok 会话与本机配置 | `grok.agents`、`grok.personas`、`grok.memory`、`grok.settings`、`grok.models` | 高级功能、原生偏好与自定义模型。管理分别追加 `.manage`。项目人格须与目标项目一致，创建采用独占写入，删除需二次确认 |
| Grok 工具 | `grok.mcp`、`grok.skills`、`grok.hooks`、`grok.workflows` 各有 `.manage`，`grok.plugins` 只读 | `/mcps`、`/skills`、`/hooks`、`/workflows`、`/plugins` 按标签取数。MCP 调用与授权分别还需 `grok.mcp.call`、`grok.mcp.auth`。`/workflow` 启动和运行控制走 prompt，按 `workflow_updated` 校正 |
| Grok 额度与权限 | `grok.billing` 依赖 `billing`，`grok.mode` 依赖 `permissions` | 账号额度、权限模式与重置。写入原生设置中的模式还需设置管理权。工具应答按独立 `clientResponse` 处理 |
| Grok 搜索与兼容维护 | `grok.historySearch`、`grok.search`、`grok.sessions`、`grok.git`、`grok.fs` | 名册全文、旧搜索接口、原生会话与工作区维护。后三者的管理动作另需 `.manage` |
| Grok 单项操作 | `grok.plan`、`grok.btw`、`grok.recap`、`grok.loop`、`grok.media`、`grok.scheduler`、`grok.feedback`、`grok.restart` | `/view-plan`、旁问、回顾、循环、媒体命令、计划任务删除、反馈和重启。反馈保留公开接口。循环和媒体命令按普通 prompt 传递 |

### 版本和隔离

`acp-hub/wire/session/runtime.go` 和 `extensions.go` 定义版本与依赖。直连 `hello`、`GET /api/status`、`GET /api/runtimes` 使用相同的运行时目录。Hub 选中设备后读取该设备的目录。连接层继续使用 wire v3，事件表沿用既有定义。客户端只执行编译期注册的动作，未知字段可忽略，目录中的文字只作元数据或原生文本。

- 版本 1 只约定 Compact。2 至 8 依次约定模型、命令及旧原生组、统计、历史、队列、交互应答、后台活动。到达每项自己的版本才按完整声明处理。旧版已握手 Grok 在版本 3 前缺组键时沿用原生接口，3 至 8 按 `grokExtensions` 补齐缺失的私有键。额度始终要求 `billing:true`。
- 版本 9 起逐项启用。`.manage` 依赖对应基础键。`grokExtensions:true` 供旧 FE 识别，单独声明它无法开启任何 v9 私有操作。显式 `false` 在所有版本优先，包括组级否决。`internal/runtime/manager.go` 仅给实际可用的 `NativeBackend` 发布有效原生能力，普通驱动宣告的原生键会被关闭。
- FE 通过 `src/store/chat/extensions.ts`、`commandAccess.ts` 和 `workspace.ts` 核对已握手设备、连接代次、运行时、会话、切换代次、工作目录、角色和当前声明。握手待定、目录过期、离线和访客均关闭私有面板与自动请求。连接报错时允许具备重启能力的所有者重启。切走再切回也会丢弃旧响应。会话建立或历史加载中暂停会话动作，设置或恢复目标、记忆整理等还需空闲。
- Hub 所有者中继沿用原路由，访客目录只投影获授权会话的运行时和已知活动、统计读键。版本 9 前保留旧组位用于活动兼容。`cmd/capri-hub/guest.go` 另有绑定目标的旧计划和活动读白名单。访客目录过滤未知和私有能力，写请求继续受 Hub 授权约束。
- `internal/server/extension_access.go` 先解析 `sessionId`、`session_id` 和 `sourceSessionId`，冲突别名或重复查询参数返回 400。旧会话操作省略目标时固定原生活动会话。再核对后端、会话、`runtimeId`、`cwd`、`sourceCwd`、新 ID 冲突和操作状态。跨归属或缺能力返回 404 或 422，忙或冲突返回 409。Git 与文件写入另受工作区写权限约束。`GET /api/extensions` 分别投影插件、钩子、技能。`session-plan`、新建和恢复的权限种子、MCP、模型配置及历史中的目标也校验相应能力。
- 网络重试保留原 URI、请求体和幂等键。Host 在幂等指纹计算之后才填充目标。写入回执未知时先读回核对，权限模式只在明确的 HTTP 400 后尝试旧拼法。自定义模型改名先写入新项再删除原项，多步失败重新读取。兼容入口的原生拒绝可能为 HTTP 200 加 `ok:false`。

### 输入、历史与搜索

`canUseImages` 同时约束选择、粘贴、拖入、排队和发送。DSH 和任何声明 `imageHandshake` 的驱动要求已建立会话且当前模型目录的 `supportsImages` 为真，当前模型行仍可显式关闭图片。Host 的 `internal/runtime/input.go` 根据实际会话复查。纯文本无需额外读模型目录。

Pi 适配器为工具结果标记 `toolFormat=pi.text.v1`。`src/scrollback/toolResult.ts` 按格式归一化，缺少格式的旧 Pi 记录才按来源识别。通用工具卡复用结果、错误、取消、图片和 diff 字段，保留可读原文回退。历史回放继续使用原始会话 ID。分叉边界、源文件隔离、回退预览与执行见[分支及回退契约](branches.md)。

名册从已加载的会话和工作区按标题、目录及末轮摘要立即检索。仅当当前运行时具有 `grok.historySearch` 时，附加 Grok 索引全文结果，按会话 ID 合并，优先保留名册标题。其他运行时的未加载正文暂未纳入。新会话优先使用本设备仍可用的偏好，再选 Host 默认和首个可用驱动。模型偏好按设备和运行时保存。

## 盘点与复核口径

阶段 09 交付点为 Host `0e7ed54`、Hub `9796961`、FE `82106c5`。阶段 10 主体提交分别为 `01a3d1a`、`09e4142`、`cf37fca`。下列计数复核至 Host `a083b9f`、Hub `a29d7ae`、FE `eb69d65`。原生分支与回退的历史加固见 Host `4adc472`、`9c4f5b5`、`89ec921`、`bd8a1a0`、`a083b9f`。

| 阶段 | Host | Hub | FE | 复用边界 |
| --- | --- | --- | --- | --- |
| 02 | `791b532` `1ed104c` | `4f2163b` | `f6b5dce` | Compact 独立协商 |
| 03 | `935be5c` | `9749efa` `2c2d439` | `fe8c0a6` `f45d8cd` `adcc71d` | 设备工作区、搜索与 Git |
| 04 | `7a29022` `0399673` | `d613db1` | `9dc89af` `95f5be8` | 模型目录、切换及回读 |
| 05 | `2135fa6` | `8fcc3c8` | `f93d9a5` `a2e7841` | 会话命令目录与原生文本 |
| 06 | `314d2de` `b5e3e3e` | `be3fac6` `6ba6e02` | `3036517` | 统计与额度边界 |
| 07 | `ca78a0e` `e9fbe0f` | `3354672` | `133b970` `492579c` | 原生历史、分支与分模式回退 |
| 08A | `4dc47aa` | `e44d4d3` | `19db223` | 队列所有权和版本 |
| 08B | `bd5f64f` | `ff90684` | `26d1881` | 待答卡及交互归属 |
| 09 | `0e7ed54` | `9796961` | `82106c5` | 活动聚合和单项控制 |

在各复核点用 `git ls-files` 遍历 FE 的 `src`、Host 的 `internal cmd`、Hub 的 `internal cmd wire/session`，仅取 `.ts`、`.tsx`、`.go`。快照可用 `git archive` 导出重算。路径匹配 `\.test\.|_test\.go$` 的单列为测试。对每行分别做下列三次 Python `re.search`，每个表达式同一行最多计一次，含注释，列间允许重叠。

```text
viewRuntime|runtimeOf|runtimeId|isGrok|grokExtensions|x\.ai/|\b(?:pi|codex|dsh)_
(?:===?|!==?|case |HasPrefix\()[^\n]*?['"](?:grok|pi|dsh|codex)(?:_|['"])
\b(?:grokExtensions|isGrok|isPi)\b
```

| 仓库与范围 | 关键字行 | 名称比较候选行 | 别名或旧组行 |
| --- | --- | --- | --- |
| FE 生产 | 374 → 358 | 33 → 19 | 3 → 7 |
| FE 测试 | 139 → 153 | 1 → 1 | 2 → 6 |
| Host 生产 | 378 → 377 | 12 → 12 | 0 → 0 |
| Host 测试 | 277 → 281 | 8 → 9 | 0 → 0 |
| Hub 生产 | 25 → 25 | 0 → 0 | 2 → 2 |
| Hub 测试 | 14 → 15 | 0 → 0 | 2 → 3 |

FE 原有 33 行中，命令注册 1、空态 2、工作区栏 1、会话动作 2、连接事件 1、历史分组 1，以上 8 行改由能力和归属驱动。工具呈现与解析 14 行收至旧格式兼容 1 行，能力边界从 11 行增至 18 行。现有 19 行全部位于 `src/scrollback/toolResult.ts`（1）和 `src/store/chat/` 的 `activity.ts`（1）、`commandAccess.ts`（2）、`extensions.ts`（4）、`modelCatalog.ts`（3）、`runtimes.ts`（7）、`workspace.ts`（1）。通用组件、命令注册、会话动作与实时事件的直接名称比较从 8 行降为 0。旧组检查增加来自兼容与显式否决。Host 12 行均在 `internal/adapters/rpc/pool.go` 翻译 Codex 与 DSH 的进程、请求及回复。Hub 保留 wire 中的旧组常量与版本注释。

另沿调用链核对字符串前缀、默认值、间接导入和专用模块。`runtimeOf` 优先用名册声明，仅旧数据缺元信息时按已知前缀和历史默认值恢复身份。Host 通过 Manager 查实际所有者，Hub 按授权会话投影。驱动注册、显示名称、日志来源、偏好与异步隔离继续使用身份。旧 ID 恢复、品牌文案、测试夹具和原生 `x.ai/` 方法名均可能命中关键字，表中候选行数只用于定位源码。

## HTTP 路由与调用证据

用临时 Go overlay 在 `Server.routes` 实际装配时记录最终 `ServeMux` 的 `/api/` 方法和路径，标记 `extensionRoutes` 入口，去重后比较集合。排除 `/events`、静态页面和 Hub 自有路由。`settings`、`personas`、`host/config` 分别有读写两条。

| 阶段 | 方法加路径 | Grok 校验组 | 新增 | 从校验组迁出 | 删除 |
| --- | --- | --- | --- | --- | --- |
| 08B | 205 | 124 | 基线 | 基线 | 基线 |
| 09 | 206 | 119 | 1 个 `POST /api/session/activity` | 5 | 0 |
| 10 | 206 | 119 | 0 | 0 | 0 |

阶段 10 为 12 GET、194 POST、203 个不同路径，注册集合与 09 逐项一致。阶段 01 退役的 61 个方法与路径在隔离 Host 逐项返回 404 或 405。

下表按 `internal/server` 的 `extensionRoutes.HandleFunc` 实参分组，省略 `/api/`，缺省 POST。将 FE `src/api` 的路径映射到 RPC 方法，再追踪 `src` 非测试业务的 `transport` 调用，补查链式 `gitFiles` 和动态分派的 `goalPause`、`goalResume`、`goalClear`。74 项有业务引用，含旧协议降级，28 项仅有封装，17 项未找到 FE 路径。后两列在旧 FE `133b970` 的 API 文件中也分别为有封装与无路径。表中记录静态调用可达性，实际执行还受能力、角色和状态限制。

| 能力 | FE 业务（含兼容） | 仅封装 | 无 FE 路径 |
| --- | --- | --- | --- |
| `clientResponse` | `permission-response` | — | — |
| `commands` | `commands-list` | — | — |
| `compact` | `compact` | — | — |
| `grok.agents` | `GET agents` | — | — |
| `grok.agents.manage` | `agents/default`、`agents/toggle` | — | — |
| `grok.billing` | `billing` | — | — |
| `grok.btw` | `btw` | — | — |
| `grok.feedback` | — | — | `feedback` |
| `grok.fs` | `fs/read-file` | — | `fs/exists`、`fs/list` |
| `grok.fs.manage` | — | — | `fs/delete-file`、`fs/write-file` |
| `grok.git` | `git/branches`、`git/diffs`、`git/files`、`git/repo-root`、`git/status` | `git/current-commit`、`git/worktree/db/path`、`git/worktree/db/stats`、`git/worktree/list`、`git/worktree/show` | `pr/status` |
| `grok.git.manage` | `git/checkout`、`git/commit`、`git/discard`、`git/stage`、`git/stash`、`git/unstage`、`git/worktree/create` | `git/checkout-commit`、`git/checkout-session-head`、`git/stage-content`、`git/worktree/apply`、`git/worktree/create-from-worktree`、`git/worktree/create-from-worktree-sync`、`git/worktree/db/rebuild`、`git/worktree/gc`、`git/worktree/remove` | `git/worktree/clean-artifacts`、`git/worktree/detach`、`git/worktree/salvage` |
| `grok.historySearch` | `session/search` | — | — |
| `grok.hooks` | `hooks/list` | — | — |
| `grok.hooks.manage` | `hooks/action` | — | — |
| `grok.mcp` | `GET mcp/list`、`mcp/read-resource` | `mcp/auth-status` | — |
| `grok.mcp.auth` | `mcp-auth-trigger` | — | — |
| `grok.mcp.call` | `mcp/call` | — | — |
| `grok.mcp.manage` | `mcp-add`、`mcp-remove`、`mcp-toggle`、`mcp/toggle-tool` | `mcp/setup`、`session-update-mcp-servers` | — |
| `grok.memory` | `memory-list` | — | — |
| `grok.memory.manage` | `memory-dream`、`memory-flush`、`memory-forget`、`memory-rewrite`、`memory-toggle` | — | — |
| `grok.mode` | `permissions-reset`、`set-mode`、`toggle-plan-mode` | — | — |
| `grok.models` | `custom-models`、`model-filters` | — | — |
| `grok.models.manage` | `custom-model`、`custom-model-delete`、`set-default-model`、`set-model-filters` | — | — |
| `grok.personas` | `GET personas` | — | — |
| `grok.personas.manage` | `personas`、`personas/delete` | — | — |
| `grok.plugins / grok.skills / grok.hooks` | `GET extensions` | — | — |
| `grok.recap` | `recap` | — | — |
| `grok.restart` | `agent-restart` | — | — |
| `grok.scheduler` | `scheduler-delete` | — | — |
| `grok.search` | `search/content`、`search/fuzzy/change`、`search/fuzzy/close`、`search/fuzzy/open` | — | — |
| `grok.sessions` | — | `prompt-history`、`session-resolve-worktree-resume`、`session-summaries/session-list`、`sessions/list`、`workspaces/list` | `session/state` |
| `grok.sessions.manage` | — | `session-add-local-workspace`、`session-import`、`session-rehydrate`、`session-repair`、`session/share` | — |
| `grok.settings` | `GET settings` | — | — |
| `grok.settings.manage` | `settings` | — | — |
| `grok.skills` | `skills/list` | — | `skills/config` |
| `grok.skills.manage` | `skills/toggle` | — | `skills/add`、`skills/refresh-baseline`、`skills/remove`、`skills/reset` |
| `grok.workflows` | `workflows/list` | — | — |
| `host.goal` | `goal/status` | — | — |
| `host.goal.manage` | `goal/clear`、`goal/pause`、`goal/resume`、`goal/set` | — | — |
| `interject` | `interject` | — | — |
| `modelCatalog` | — | — | `models/list` |
| `modelSwitch` | — | — | `session/config-option` |
| `rewindConversation` | `rewind-points` | — | — |
| `subagentList` | `subagent/list-running` | `subagent/get` | — |
| `taskList` | `task-list` | — | — |
| 按分叉或回退操作 | `rewind-execute`、`session-fork` | — | — |

### 兼容入口的处理

- `cmd/capri-tray` 与三仓脚本未查到表内原生接口直调。Hub 的所有者转发能够承载外部调用，访客仅在上述白名单内读取。现有 Host 日志仅统计 `[api-count]` 匹配行数，结果为 0，缺少可用于推断外部使用量的样本。保留表中仅封装和无 FE 路径的公开接口，后续按版本、路径与状态码核对真实调用来源。
- 会话列表和摘要优先用 `sessions` 和 `session-summaries/workspace-list`，Host 状态用 `session-state`，历史用 `session-updates`。模型读写优先用 `runtime-models`、`set-model`，旧 `session/config-option` 只接受 `model`、`reasoning_effort` 并复核切换权限。后台列表优先用 `session/activity`。原生导入、修复、重建、分享、工作区注册、单个子代理详情等缺少完全等价的标准动作。
- 常规文件浏览、Git 和工作树使用[工作区接口](capri-protocol.md#设备工作区-v1)。原生工作树数据库、清理、救援、会话头检出、PR 状态及直接文件写删仍有特有语义。MCP 配置与授权可从 `/mcps` 操作，原生 setup、鉴权状态与会话级服务器更新仍需具名接口。技能目录与启停使用 `/skills`，安装、配置、基线重置及反馈保留提供者入口。
- `POST /api/xai-call` 在校验组外单独注册。旧 FE `69bfc4c` 有通用方法，`4c3f99e` 已移除。当前 `src/api/rpc/core.ts` 的 `xaiCall` 调用具名 HTTP 路径。[旧版 Grok 记录](grok-1.0.89-acp-delta.md#remaining-recommendations) 曾提到用通用入口刷新模型。当前仅保留 `x.ai/session/state` 和 `_x.ai/session/state`，检查 `grok.sessions` 后仅转发规范化的 `sessionId` 和 `cwd`。推荐 `POST /api/session/state` 显式传两项。其他方法拒绝，通常返回 422，工作区禁写时 Git 或文件请求可返回 403。曾依赖任意方法透传的外部调用方需改用具名接口，缺少等价动作时需单独定义契约。
- 真实 Grok CLI 1.0.112 通过旧入口向实际子代理发消息得到 `Method not found`，详见[活动验证](activity.md)。移除 FE 未使用的发送组件、store 动作、RPC 和幂等清单项。`POST /api/subagent/message` 保留阶段 09 的 422 语义，子代理查看与取消使用原有独立能力。

## 验证记录与接入边界

隔离目录中使用真实 Grok、Pi 可执行文件和本地合成模型。浏览器使用隔离 Chrome。附加驱动和修改能力的原生后端通过临时 Go overlay 注册。

| 组合 | 核对结果 |
| --- | --- |
| 仅 Pi 与三个临时驱动 | 创建、发送、取消、重连、回放和声明的标准操作可用。最小驱动与复用模型、命令、Compact 的驱动只需实现和注册。不同 ID 相同能力的菜单、请求与呈现一致。Pi 单独开页和切入时无多余的原生设置请求 |
| Grok 与 Pi 混合 | 默认收起七项，搜索及精确命令可用。创建并确认删除测试人格，设置 12345 Token 预算，查看、暂停、恢复和清除目标，读取记忆。标题与共同目录均命中，Grok 全文按授权补充，刷新保留设备偏好，切 Pi 后无私有读写 |
| 相同 Grok ID 改变能力 | 完整、只读、显式关闭、缺键四组的直连 hello、status、runtimes 和 Hub 的设备 status、runtimes 一致。只读组仅开放代理、人格、目标、记忆、插件，8 个写请求返回 422，聚合读取只含插件。关闭和缺键组保留旧组真值，尝试面板和精确命令后私有请求和误发 prompt 均为 0。恢复完整能力后可重新操作 |
| 旧 FE 与旧 Host | FE `133b970` 配版本 9 Host，验证多题、目标控制、Pi 允许和拒绝、空与多行编辑。新 FE 配版本 7 Host，验证高级入口、独立预算、目标控制、人格、记忆与 Pi 常用链路 |
| 目标及旁路 | 错运行时、目录、混合运行时错目标及 ID 冲突分别拒绝，7 类通用入口旁路被拒。两个同目录 Grok 会话中后者活跃，具名和兼容状态查询分别命中指定会话，8 份原生 JSONL 内容一致。兼容状态缺 `cwd` 时原生返回 200 和 `ok:false` |
| DSH 触屏与模型输入 | Chrome 模拟触屏，真实 Host 连接模拟 DSH 的 stdio 进程。握手完成前隐藏选图。纯文本能力下，选图、粘贴、拖入均受限，直发图片返回 422。开启图片后切换模型，三种入口的图片在一次提交中送达。两组审批均只回复一次 `allow-fixture`，私有请求为零 |

集成复核补充了访客首屏回放和同 ID 双设备切换（FE `36dc238`）、记忆整理的只读与无会话提示（`a104d8b`）、旧提问超时配置和新卡绝对截止时间（`8dd19e9`）、计划跨设备的迟到响应（`eb69d65`）。Hub `a29d7ae` 对旧 `session-plan` 同样按授权重建请求，覆盖 `sessionid`、`SessionID`、`CWD` 等大小写别名和多余字段。详见[访客和活动回归](activity.md#浏览器和权限回归)。

在同一工作目录建立两个真实 Grok 临时会话，只授权访客读取第一个，保持第二个活跃。经 Hub 传入混合大小写的目标字段，旧计划接口仅返回第一个会话的计划。用软链接和硬链接分别指向第二个会话的文件后，计划正文为空，`meta`、`lite` 和 `full` 历史均返回 409。恢复测试目录后，两份计划和两份原生历史均与测试前逐字节一致。

Host `go test ./...` 与 `go test -race ./internal/runtime ./internal/acp ./internal/server ./internal/adapters/...` 通过。启用真实 Pi、Grok CLI 的原生历史与回退定向测试覆盖 4 个包、42 个顶层测试，全部通过。Hub 与 `wire` 子模块各自 `go test ./...` 通过，Hub 命令与中继包的 race 检查通过。回归包括 `TestCapriHostWithoutNativeBackend`、`TestExtensionTargetAndPrivateBypasses`、`TestProjectPersonaDirectoryOwnership`、`TestGuestIgnoresPrivateAndUnknownExtensions` 和 `TestNativeExtensionDependencies`。

阶段 08 至 10 集成复核的 FE 定向 Vitest 共 128 个文件、1,900 项通过，包含权限矩阵、过期响应、图片握手、工具历史、混合搜索与幂等清单。`pnpm run lint` 和 `pnpm run build` 通过，仍有 24 条 lint 警告和分包体积提示。文件行数检查覆盖 411 个文件，13 个存量超限文件均符合基线，三阶段合计降低 9 项基线。

### 阶段 11

1. 用真实第五个驱动实现 `Driver.Info`、`Driver.Open`、`Peer.Start`、`Peer.Cancel`、`Peer.Done`、`Peer.Close`，在 `cmd/capri-host/main.go` 注册。验证原生 ID 创建、`OpenOptions` 恢复、`Sink` 事件归属、取消、进程退出、Host 重启与历史再加载。按需实现 `Models`、`ModelPreviewer`、`Commands`、`Compactor` 并声明对应键。复用现有标准语义可直接沿用 Host 路由、Hub 投影和 FE。
2. 用真实多设备和重连验证选择 Host、目录代次、同 ID 能力变化、会话切换与迟到响应。覆盖所有者及访客的直连和中继边界，交叉核对旧版客户端、名册、原生历史与工作区。分支和文件回退需按[分支契约](branches.md)单独实现和验证。
3. 使用可隔离的真实账号验证额度、密钥、自定义模型写入、MCP OAuth 与工具调用，补充 DSH 真图与模型限制、付费模型的长回合及预算校正。现有合成模型、模拟 Peer 和组件矩阵仅覆盖协议与状态变化。
4. 新增全新额度来源、跨驱动目标循环、专用面板或新写入语义时，需要定义共享载荷和权限、Host 可选接口与按归属分派、Hub 授权投影及 FE 静态处理器。对公开兼容入口补充实际调用证据，尤其是通用入口收窄后的外部依赖，再决定后续迁移范围。
