# Capri 多运行时指南

每台设备运行一个 Host，和 Hub 配对一次。浏览器选定设备后，在新对话页选择运行时和工作目录。只有一种可用运行时时会自动选中。已创建的会话绑定原运行时，重进会话无需重新选择。浏览器按设备记住新对话的偏好。

## 在本机试用 Pi

在终端确认 `pi` 已能使用你的模型。从 Releases 下载 `Capri-host-<版本>-<darwin 或 linux>-<arm64 或 amd64>.zip`，解压后进入该目录。以下命令使用独立端口和配置目录，并显式启用随附的审批扩展。

```sh
PORT=18765 CAPRI_HOME="$PWD/capri-data" CAPRI_DEFAULT_RUNTIME=pi \
CAPRI_PI_APPROVAL_EXTENSION="$PWD/pi-approval.ts" ./capri-host
```

打开 `http://127.0.0.1:18765`，新建 Pi 对话。按 Ctrl+C 退出。单独的 `CAPRI_HOME` 隔离 Capri 的配对、偏好与历史索引，Pi 依然使用当前用户的原生配置、凭据和会话目录。若从源码运行，扩展路径改用 `"$PWD/extensions/pi-approval.ts"`，可执行命令改用 `go run ./cmd/capri-host`。

接入已有 Hub 时，沿用原有配对流程。保持同一设备只有一个正在连接该 Hub 的 Host，每台设备使用不同的 `HOST_ID`。Host 和 Hub 使用 wire v3，会话协议当前为 v13。升级时同步更新 Hub、Host 和独立部署的 Web 前端。不要将未配置访问令牌的 Host 直接暴露在公网。

## 配置与选择

从托盘打开「设置」，或在这台 Host 的网页打开 `/settings`。通过 Hub 访问时，使用 `/settings?host=设备ID` 指定目标设备。在「Agent 运行时」选择默认运行时、填写命令名或绝对路径。Host 启动时自动查找路径为空的 CLI，将找到的绝对路径写入 `config.json`。单独点击某行的「探测」会重新查找该 CLI，成功后立即保存新路径。Pi 历史目录可选，须填写已存在的绝对目录路径。已有浏览器偏好优先于 Host 默认值。

点击「探测」时，macOS 和 Linux 在登录 Shell 中执行 `which`，Windows 用系统和用户的最新 Path 加上 Host 继承的 Path 执行 `where.exe`。Host 只接受可执行文件的绝对路径。若命令没有返回可用路径，Host 会继续搜索 PATH 和 `NVM_BIN`、Volta、asdf、`~/.nvm/versions/node/*/bin` 等常见目录。

安装新 Agent 后，点击「刷新能力」重新读取 PATH 并补齐空路径。开关默认开启，点击后立即保存。关闭后仍可查看路径和可用状态，聊天页会隐藏该 Agent 和对应会话。重新开启后可继续使用原会话。正在执行任务时，请等任务结束后再关闭。

手填路径或修改默认运行时后点击「保存」，新发现的 Agent 和默认运行时立即生效。替换路径后，下次启动该 Agent 进程时使用新路径。已有进程继续服务当前会话。页面会列出优先于文件的运行时环境变量。

修改 Pi 历史目录、工具审批扩展，或清空已启用的 Agent 路径且自动查找失败时，需从托盘菜单重启 Host 或手动重启命令行进程。若端口或钥匙已改，请从新地址打开设置并重新认证。

要逐次确认 Pi 模型工具调用，点击「填入随包扩展」，保存并重启。该扩展默认关闭。macOS 应用的文件位于 `Capri.app/Contents/Resources/pi-approval.ts`，Windows 托盘包位于 `Capri/bin/pi-approval.ts`，macOS 和 Linux 命令行 zip 中位于 `capri-host` 旁。单独下载的裸二进制需要另行提供扩展文件，源码位置为 `extensions/pi-approval.ts`。

`GET /api/host/config` 和 `POST /api/host/config` 返回 `capabilityVersion`、`running.instanceId`，以及存在覆盖时的 `runtimeEnv` 变量名。`runtimeHotReload: true` 表示 Host 支持即时应用命令路径和默认运行时，保存时按实际应用结果返回。`runtimeSwitches: true` 表示支持独立开关和自动保存探测结果。向配置接口单独提交 `{"detect_runtimes":true}` 可重新扫描并保存空缺路径。保存只提交改动字段，传空字符串可清除运行时覆盖。`GET /api/runtimes` 的 `instanceId` 随 Host 进程重启变化。`POST /api/host/detect-runtime` 的 `target` 支持 `agy`、`grok`、`pi`、`codex`、`dsh`、`opencode` 和 `pi_approval_extension`，成功返回 `ok` 和 `path`。这些设备设置仅供有权管理该设备的用户使用。

可在 `CAPRI_HOME` 下的 `config.json` 中合并以下字段。默认目录是 `~/.capri-host`。修改后重启 Host。环境变量优先，省略未使用的字段。

| 配置字段 | 环境变量 | 含义 |
| --- | --- | --- |
| `default_runtime` | `CAPRI_DEFAULT_RUNTIME` | `agy`、`grok`、`pi`、`dsh`、`codex` 或 `opencode`。已有浏览器偏好优先。Host 首选项为空或不可用时，按运行时 ID 升序选择第一个可用项 |
| `runtime_enabled` | — | 按 ID 配置开关，例如 `{"codex":false}`。未指定的 Agent 默认开启 |
| `pi_bin` | `PI_BIN` | 默认自动寻找 `pi`。托盘环境找不到时指定绝对路径 |
| `grok_bin` | `GROK_BIN` | 自动探测 Grok Build，也可指定命令名或绝对路径 |
| `pi_sessions_dir` | `CAPRI_PI_SESSIONS_DIR` | 可选。启动时发现这个绝对路径下的 Pi 原生 JSONL 历史，如 `~/.pi/agent/sessions` 展开后的路径 |
| `pi_approval_extension` | `CAPRI_PI_APPROVAL_EXTENSION` | 可选。指定随附的 `pi-approval.ts` 绝对路径 |
| `agy_bin` | `CAPRI_AGY_BIN` | 自动查找 `agy`。填写命令名或绝对路径，Host 自动追加 `acp` |
| `dsh_bin` | `CAPRI_DSH_BIN` | 自动查找 `dsh`，可指定命令名或绝对路径 |
| `codex_bin` | `CAPRI_CODEX_BIN` | 自动查找 `codex`，可指定命令名或绝对路径 |
| `opencode_bin` | `CAPRI_OPENCODE_BIN` | 自动查找 `opencode`，直连 OpenCode V2 原生 HTTP/SSE 服务 |
| `hub_quic` | `HUB_QUIC` | 可选，默认 `false`（直连 WebSocket）。设为 `true` 后优先尝试 QUIC，失败自动回退 WebSocket |

```json
{
  "default_runtime": "pi",
  "pi_bin": "pi",
  "dsh_bin": "dsh",
  "codex_bin": "codex"
}
```

只在信任 Host 及其访问者时启用额外运行时和历史目录。配置原生历史目录会让有此 Host 访问权的用户看到相应对话。访客继续按指定主机和会话授权。

## 模型和推理强度

在「通用设置 → 新对话默认值」展开一个 Agent，选择默认模型和该 Agent 支持的权限。偏好按 Host 和 Agent 保存在当前浏览器中。草稿中手动选择的值优先。模型选「自动选择」时，优先沿用可用的 Hub 记忆，再使用 Agent 的默认模型。Pi 的工具审批由 Host 上配置的扩展控制。

点击输入框下方的模型名或输入 `/model`，也可以输入 `/model 完整ID [档位]`、`/effort 档位`。同名模型使用完整 ID 消歧。空对话的选择在首次创建时确认，若档位被拒绝，先核对显示的实际值再发送。

| 运行时 | 空态预览和浏览器偏好 | 会话目录和选择 |
| --- | --- | --- |
| Grok | `x.ai/models/list`，支持浏览器偏好 | 根据目标 ACP 快照提供档位和可选窗口。菜单的原生默认配置按钮单独写入，设置中的「模型」管理自定义条目和过滤 |
| Pi | `--no-session` 离线预览，支持浏览器偏好 | 当前模型读取 `get_available_thinking_levels`，其他条目按各自映射，切换后回读。图片按模型输入类型限制 |
| Codex | 创建前可预览 | `model/list` 分页读取可见模型、输入类型和档位，选择作为下一次 `turn/start` 的参数。`model/rerouted` 更新当前值 |
| Antigravity CLI | 首次建会话后，草稿可预览缓存的模型目录 | 从 ACP `configOptions` 读取模型、思考档位和模式。可用档位以当前模型为准 |
| DSH | 创建前可预览 | `configOptions` 支持提供者分组，先选模型再按当前选择器设置强度。图片取自 ACP 握手 |
| OpenCode | 服务已运行时可预览（不启动进程） | 直连 OpenCode V2 `/api/model`，支持 `providerID/model`（含多层 `/`）、variants 推理档位、图片能力及上下文窗口 |

Antigravity CLI 支持用 `/clone` 复制完整对话，用 `/fork` 选择分叉点。Host 通过独立 ACP 连接回放原生历史并调用 `session/fork`。agy 1.6.3 仅提供最新进度。支持分叉游标的版本可以选择带有可用游标的回复。子会话沿用主目录与附加目录。

- `/rename 标题` 将自定义标题保存在当前 Capri Host，侧栏和搜索都使用该标题。agy 终端仍显示原生标题。
- 运行中可直接引导，也可以对排队消息点击「立即发送」。agy 在接收新输入时可以提前结束前一个 ACP 请求，Host 会继续接收后续回复。
- `/compact` 在空闲时压缩当前上下文，使用 agy 提供的无参数命令。上下文用量以 agy 返回的数值为准。
- agy 1.6.3 的 `ask_question` 工具失败并返回选项时，可选择答案并点击「填入回复」，编辑后再发送。
- 输入框下方显示会话轮次、工具调用步数、缓存命中率和输入输出 Token。用 `/usage` 查看调用次数、总量和多模型明细。统计范围为当前会话，子 Agent 有独立记录。输入包含缓存读取和写入，输出已包含推理 Token。Host 将 agy 每轮累计值转为增量，回合结束后按原生 `transcript.jsonl` 校准。历史日志缺少单独的推理用量和费用，记录有缺口时会提示用量不完整。
- 可在对话中要求 agy 派出子 Agent 或在后台运行命令。点击子 Agent 卡片查看任务说明、进度及发给父会话的最近一条回复。点击后台任务卡片查看实时日志，长日志显示末尾 256 KiB。重新打开会话可查看原生记录中保留的结果。
- agy 1.6.3 接入了 `subagentList`、`taskList` 和 `taskOutput`。当前 ACP 接口缺少向单个子 Agent 投递消息、取消单个子 Agent 和终止单个任务的控制方法。
- 侧栏「永久删除」会调用 `agy conversations clean` 删除原生会话。Host 核对完整会话 ID、主目录以及删除后的原生索引。

在新对话中选好主目录，点击输入框上方的「添加附加目录」即可让 agy 同时访问其他项目。发送前可以点目录标签移除。Git、`@` 路径补全和 `/search` 仍使用主目录。

普通驱动在 Peer 实现 `Models`，并声明 `modelCatalog`。只读驱动将 `modelSwitch` 设为假，写方法返回 `ErrUnsupported`。支持切换的驱动应在写入后返回实际目录，即使只成功了一部分。若支持无会话预览，由 Driver 实现 `ModelPreviewer` 并声明 `modelPreview`。按需声明 `reasoningEffort` 和 `modelPreference`。能力版本、作用域及确认方式见[模型协议](capri-protocol.md#模型目录与选择)。

### 扩展目录与额度

所有运行时的 MCP、插件、技能、钩子、代理、工作流与会话改动面板统一经由 `/api/session/catalog/*` 提供，按运行时声明的 `catalog.*` 能力自动开放，无需供应商分支。支持无会话目录的运行时（如 Grok）通过 `catalogRuntimeScoped:true` 在空对话即可读取 MCP、插件和代理列表。

点击「设置」左侧的「额度」查看当前设备的 Magpie 余额、重置时间和用量，可切换今天、近 7 天或近 30 天。Host 默认读取本机 Magpie 的网关端口，地址与鉴权配置见[统计接口](capri-protocol.md#统计能力与读数边界)。

### Slash 命令

在会话里输入 `/` 查看当前可用命令，`/help` 列出同一批命令和别名。Tab 补全，Enter 执行。Pi 的扩展命令、提示模板和 `/skill:名称` 来自 `get_commands`。Grok 的 `/workflow 名称 参数` 启动工作流，`/workflow runs` 打开运行面板，`/workflows` 浏览目录。扩展面板按标签加载已安装插件、技能、hooks 和工作流，支持技能启停与 hooks 热重载。

在「设置 → 高级 → 高级功能」查看当前运行时支持的代理、人格、记忆和目标。会话目标可独立启用。`/agents`、`/personas`、`/memory`、`/dream`、`/flush`、`/remember` 和 `/goal` 在默认列表及 `/help` 中收起，输入关键词搜索或直接输入完整命令即可使用获准的操作。可在高级区域填写目标与可选 Token 预算，也可输入 `/goal 整理报告 --budget 12345`，用 `/goal status`、`/goal pause`、`/goal resume`、`/goal clear` 查看、暂停、恢复或结束目标。运行中的目标及待答卡在会话里继续显示。

恢复会话时，`restoreSavedEffort` 允许在模型 ID 映射后沿用已保存的推理档位。运行时显式返回空串时清空档位。命令目录中的 `reservedPromptCommands` 用于保留工作流、循环和媒体命令名，避免同名命令或别名绕过授权。两项均按会话所属驱动判断。

已有驱动在 `Info().Capabilities` 中声明 `commands:true`，由 Peer 实现 `protocol.Commands` 的 `Commands(context.Context) ([]protocol.Command, error)`。只需提供当前会话允许用户调用的公开元数据，由已有 `Start` 处理原生文本。新面板、专用权限和需要独立 RPC 的动作涉及交互或写入语义，需另行约定能力、路由和 FE 处理器。扩展按操作逐项声明读写能力和依赖。详见[命令协议](capri-protocol.md#slash-命令目录)、[私有扩展与接入边界](private-extensions.md)和[独立驱动回归](../internal/server/http_commands_test.go)。

## 设备工作区

同一设备上的 Grok、Pi、Codex、DSH、Antigravity CLI 和最小驱动共用目录选择、`@` 路径补全、`/search` 正文检索与 Git 面板。在空对话先选目录，已有会话沿用该会话的目录。Host 按本机 Git 可用性和授权发布能力。桌面和移动端均可查看状态、两种差异、提交历史、分支及 stash。获取远端状态需手动点击 Fetch。

`CAPRI_WORKSPACE_READ_ONLY=1` 禁用新建目录、Git 写入、同步及工作树创建。`CAPRI_WORKSPACE_OFFLINE=1` 单独禁用 Git 同步。两项均为启动 Host 时的环境变量，默认关闭。它们约束工作区 API，运行时工具和命令仍由各自的权限策略管理。访客只看授权会话的分支和工作树标记。

提交、分支管理、同步和创建工作树需要选择仓库根目录。首次提交后，可在空对话打开 Worktree 开关，首条消息将创建独立工作树并在其中开始会话。带历史的 `/fork --worktree` 依赖原生后端的注册和恢复能力。详见[工作区接口与授权范围](capri-protocol.md#设备工作区-v1)。

Pi 和 Grok 均可通过 `/clone` 完整复制当前分支并共用目录。Grok 的 `/fork` 和 `/fork --no-worktree` 也完整复制。要按轮分叉，在会话信息选择分叉点，或使用回复旁的分叉动作。Grok 保留所选轮及回复，Pi 停在该提问之前并回填草稿。旧 Pi v1 数据先完整复制，再在副本上选点。

Grok 的 `/rewind` 直接修改当前会话或目录。可选仅对话、仅文件或两者一起，回到所选轮开始前。文件模式会覆盖或删除快照涉及的文件，影响共用目录的其他会话。检查列表并确认，有外部修改还需另行确认。回退无法自动撤销。详见[三轮对照、各入口和文件影响](branches.md)。

## Pi 工具审批

驱动须声明 `clientResponse:true` 才能应答。普通驱动通过 `Sink.Ask` 发布请求，客户端统一用 `POST /api/client-response` 回传会话、请求 ID、收到时间、交互类型和应答。驱动将原生请求转换成 `Interaction`，为选项保留稳定 ID，按连接传入唯一 `NativeID` 去重，以闭包绑定原始连接，并用 `Answer.Cancelled` 处理取消或超时。多行编辑通过 `Input`、`AllowInput`、`Multiline` 和 `Prefill` 表达。自管 `SessionStore` 要支持应答，还需实现 `InteractionResponder`，在同一个临界区核对会话、创建时间、选项、截止时间并认领。新增复合表单或专用授权范围需要同步定义载荷校验、可交互视图及访客投影。详见[交互协商与时序](capri-protocol.md#交互协商与时序)。

Pi 的 `permissions` 只表示是否配置工具审批扩展。两种配置均可通过 `clientResponse` 处理普通 UI 的 `select`、`confirm`、`input` 和 `editor`。无法识别的双向 UI 请求按取消处理。

未配置扩展时，Pi 使用本机原有策略，通常直接执行工具。随附扩展通过 `tool_call` 逐次请求确认，显示工具、工作目录及主要参数。拒绝、取消和超时都不会批准本次调用。配置了该扩展但未收到就绪信号时，Host 拒绝启动这个 Pi 会话。该机制覆盖经过 Pi 工具钩子的调用。其他扩展自身执行的代码仍受操作系统账户权限约束，建议只在受信任的项目中使用。

## 支持范围

- 输入 `/` 打开共用命令菜单。已有会话会加载 Pi 的扩展、提示模板和技能（`/skill:名称`）。`/model` 和 `/effort` 使用 Pi 的目录和支持的推理档位。扩展的 `editor` 保留多行预填和缩进。
- 忙时 Enter 按通用偏好排队或引导，Ctrl+L 引导一次。设置和队列上的「下条」切换后续输入偏好。Host 暂存普通待发消息，可编辑正文、删除、排序、立即发送，编辑保留附图。当前回合运行中立即发送会转为原生引导。Pi 的跟进策略选为「一次投递全部」后，运行中的跟进消息交由 Pi 排队。已交给 Pi 的引导及跟进消息只能整体清空未送达部分。`/clear-queue` 清空队列；取消或失败暂停后续消息。未发队列只保存在 Host 内存中。
- 在空输入框按 `!` 进入直接命令模式，空闲时通过 Pi 的 `bash` 执行，可中止并回放。此操作以 Host 用户身份运行，经过 Pi 的 `user_bash` 钩子。随附的 `tool_call` 审批扩展只覆盖模型工具。
- 工具使用现有工具卡。支持运行中输出、耗时、截断提示、图片放大、Edit 行号与增删统计、搜索和目录列表。过程中只广播限频预览，结束时保存结果。旧版已保存的工具记录无法补回当时丢弃的内容。
- 点击底栏运行时名称进入会话信息。`/clone` 复制当前分支，`/fork` 选择历史提问并在新会话回填草稿，`/tree` 查看分支树并可从提问派生新会话。源会话保持原位置。`/compact [说明]` 手动压缩，`/rename 标题` 同步原生名称。`/export` 沿用已加载内容的 Markdown 导出。
- 每个活跃 Pi 会话占用一个进程。Host 最多保留最近使用的 2 个空闲 Pi 进程，空闲满 2 分钟后也会回收。运行中、压缩中、等待应答、有排队消息或仍有未落盘历史的会话单独保留。回收后可直接查看历史，下次发送消息时按原会话恢复。浏览器断开不会停止任务。Host 退出会停止子进程，之后可恢复已保存的上下文，不能从中断的工具调用中间继续。
- 使用本机 Pi 1.10.0 验证。需要支持 `--session-id`、`get_available_thinking_levels` 和 `agent_settled` 的版本。图片和思考等级还取决于当前模型。
- 使用 Antigravity CLI 时，先在 Host 终端运行 `agy` 完成登录，用 `agy acp --help` 确认版本支持 ACP。选择「Antigravity CLI」新建对话，或从侧栏打开原生会话。侧栏可搜索本地索引中的会话标题和摘要。索引不可用时，Host 通过 `session/list` 搜索标题。打开会话时通过 `session/load` 回放历史，发送时用 `session/resume` 继续对话。
- DSH 使用 `dsh --profile acp`。Codex 使用 `codex app-server`，启用工作区写入和按需审批。两者各自复用一个进程，支持创建、恢复、发送、取消和基本模型控制。DSH 图片按握手能力判断。Codex 支持单问题交互、命令和文件变更审批，额外权限申请默认不授予。两者尚未用真实付费模型验证完整回合。
- Pi 对话只保存在 Pi 的原生 JSONL 文件里。Host 用 Pi 返回的文件路径恢复本机创建的会话。配置 `pi_sessions_dir` 后，启动时还会发现该目录下的会话，包括由其他 Host 创建的 Pi 会话。终端追加的消息在下次读取空闲会话历史时可见。避免两个进程同时写同一份会话。
- `CAPRI_HOME/sessions` 下的 Pi 索引保存会话 ID、工作目录、原生文件路径、模型和统计等元数据。已保存会话的标题从 Pi 文件恢复。生成期间，Host 在内存中暂存当前回合，供断线重连。重启后可回放 Pi 已写入的内容。旧版 `pi_*.jsonl` 副本仍留在原处，Host 回放时忽略它们。
- 在 Capri 新建或继续的 Codex 和 DSH 会话由各自的运行时保存正文。Host 在 `CAPRI_HOME/sessions` 保存索引和隐藏标记，重连时将原生历史与内存中的当前回合拼接。首次回放旧版 Host 管理的会话时，若原生历史暂时不可读或为空，可从旧 JSONL 查看历史。Host 逐条核对事件内容，只有完整匹配且索引更新成功后才清理旧副本。
- 具备 `nativeDirectDelete` 能力的运行时（Grok、Pi、AGY、OpenCode）均可在会话菜单或通过 `/delete` 确认永久删除，统一调用 `POST /api/session/archive`（`action:"deleteDirect"`）。Host 核对工作目录、会话 ID 和文件归属后清理原生记录和本机索引。
- DSH 和 Codex 从侧栏归档，在「已归档会话」中恢复或永久删除。DSH 仅在支持原生写入锁的 Unix 主机上开放独立 JSONL 存储的永久删除。操作会清理该会话的各代日志、投影缓存、归档标记和 Host 索引。

## 开发约定

普通驱动按原有 `Driver`、`Peer` 六个必需方法接入，提供真实会话工作目录即可复用设备工作区，无需实现 Git、搜索或 shell。支持输入框文件引用时声明 `fileReferences:true`。按需实现 `Brancher`、`Rewinder`、`WorktreeResumer` 并逐项声明能力。只有提供原生工作区注册及会话恢复的后端才声明 `worktreeResume`。详见[分支能力和恢复契约](branches.md#能力兼容与驱动接入)。

Host 在 `internal/runtime` 管理会话，`internal/eventbus` 为直连和中继分配同一套序号。`internal/protocol` 定义驱动和宿主会话接口。Grok 适配器保留原生会话、队列与扩展。未找到 Grok 时，Host 直接使用可用驱动。接口、事件和能力规则见 [Capri 会话与运行时协议](capri-protocol.md)。

`GET /api/runtimes` 返回 `capabilityVersion`、运行时列表和默认值。`POST /api/session` 接收 `runtimeId`、`cwd`，可附带 `runtimeModel` 和 `runtimeEffort`。创建响应直接返回 `sessionId`。发送和取消必须使用该 ID。`POST /api/runtime-models` 传 `runtimeId`，查询已有会话时附 `sessionId`。选择模型复用 `POST /api/set-model`。会话 ID 对 Hub 是不透明的。

## Capri 会话协议

直连和 Hub 中继共用 `acp-hub/wire/session` 的路径和数据结构。客户端从 `GET /api/runtimes`、`GET /api/status` 或直连 `hello` 读取运行时条目的 `capabilities`，按 `sessionInfo`、`sessionStats`、`contextUsage`、`sessionUsage` 展示入口。点击输入框下的运行时名称可查看会话信息。支持的会话也可输入 `/session-info`、`/context`、`/usage`。

| POST 路径 | 请求字段 | 成功响应中的数据 |
| --- | --- | --- |
| `/api/session-info` | `sessionId` | `session` 含标题、工作目录、状态、主机、模型、思考强度和已知窗口 |
| `/api/session/info` | `sessionId` | `result` 含模型、API、轮数和 `context`。支持细分的 Agent 可附带分类和自动压缩阈值 |
| `/api/session/usage` | `sessionId` | `result` 含累计用量、调用次数、费用和可用的 `modelUsage` |
| `/api/session/compact` | `sessionId`、可选 `customInstructions` | `result` 为原生压缩结果。支持的会话可从会话信息面板或 `/compact [说明]` 发起 |
| `/api/session-stats` | `sessionId`、`cwd` | `stats` 含轮数、工具步数、耗时、吞吐和缓存命中率。`context` 为当前窗口快照 |
| `/api/git-info` | `sessionId`、`cwd` | `branch`、`isWorktree`、`mainRepo` |

统计入口按驱动显式声明的能力开放，包括 `sessionInfo` 和 `sessionStats`。输入框下方的统计条在连续调用增量到达时就地更新，运行中缺少可用增量 15 秒后补读。会话信息先展示已有名册与设备快照，点击「查看运行时明细」读取更多字段。访客仅在已有授权会话内读取统计。详见[统计字段与合并规则](capri-protocol.md#统计能力与读数边界)。

### 接入新 Agent

### 忙时输入与托管队列

六个必要方法足以接入普通驱动。通过 `Driver.Info` 单独声明 `followUp`、`steer`。自管输入的 `Peer` 用 `Start` 接收消息，在接手下一条时经 `Sink.Emit` 发布 `Dequeue`。只需 Host 保管普通待发消息的驱动可声明 `hostQueue`、`followUp`，再按需开放 `queueEdit`、`queueRemove`、`queueReorder`、`queueClear`、`queueInterject`。需要引导时同时实现 `protocol.HostQueue`，由 `Steer` 报告是否排队、`ClearQueue` 返回实际移除数量，依次报告 `SteerDrained` 和含实际内容块的 `Dequeue`。明确拒绝返回相应协议错误，结果未知时 Host 暂停后续派发。`queueEditLock` 和原生偏好仅供具备对应语义的原生后端使用。新增此类普通驱动只需适配器与注册，既有通用路由和输入框按能力接入。详见[队列与运行中引导](capri-protocol.md#队列与运行中引导)。

新增运行时优先复用已有的输入框、快捷键、队列和模型菜单。通过运行时能力声明支持的操作，只有现有交互无法表达的新功能才增加专用入口。

1. 实现 `internal/protocol.Driver`、`Peer`，在 `Info()` 中声明可选能力。Host 从普通消息、工具开始和完成事件计算基础统计。模型控制实现 `Models`，支持离线模型目录时声明 `modelPreview` 并实现 `ModelPreviewer`。通用扩展（MCP/Plugins/Skills/Agents/Hooks/Workflows）优先使用 `catalog.*` 能力与 `/api/session/catalog/*` 路由，无需新增供应商专属协议或前端装配。历史回放建议使用 `protocol.ReplayBuilder` 统一时间戳和 `elapsed_ms` 数值类型。
2. ACP 的 `usage_update` 或 RPC 的回复结束事件均可发出 `protocol.Event{Type: protocol.Usage, Context: window, Usage: call, Model: modelID}`。`Context` 是窗口快照，`Usage` 是单次调用增量 `*protocol.UsageDelta`，两者可独立提供。Host 负责会话归属、广播和回放。压缩后未知的已用量传 `Used: nil`，零占用传指向 0 的指针。
3. 具备累计快照的 RPC 实现 `LiveStats.RefreshStats`，用快照覆盖对应总量。具备原生历史的驱动实现 `NativeStats.Statistics`，按会话、时间范围聚合。相同消费只取一个来源。声明 `sessionUsage:true` 后才能读取会话用量，支持窗口详情时声明 `contextUsage:true`。驱动应在发出事件前按原生调用标识去重，保留已知零费用和估算标志。缺少实时统计接口时可由 Host 汇总标准历史。

### 接入后台任务与子代理

驱动在 `Info().Capabilities` 逐项声明能力，并按需实现 [Driver 的可选接口](../internal/protocol/activity.go)。Host 同时检查驱动可用、键为 `true` 和方法存在。基础 `Driver`、`Peer` 的六个必要方法保持原契约。只读任务驱动仅需 `taskList` 和 `ActivityTasks(ctx, HistorySource)`，见[普通驱动与 HTTP 回归](../internal/server/http_activity_test.go)。

| 能力 | 可选接口 | 驱动职责 |
| --- | --- | --- |
| `taskList` | `TaskRegistry` | 列出本会话注册表内的后台任务，带 `running` 及显式终态 |
| `subagentList` | `SubagentRegistry` | 列出仍在运行的子代理，区分取消 ID、父 ID 和回放用子会话 ID |
| `taskProbe` | `TaskProber` | 提供本会话存活证据，Host 计算游离提示 |
| `taskOutput` | `TaskLogger` | 按会话和任务 ID 读取详情 |
| `taskKill` | `TaskKiller` | 校验注册表归属，传递 `clientUi` 或 `teardown`，返回 `TaskKillResult{taskId, outcome}` |
| `subagentCancel` | `SubagentCanceller` | 按父会话和子代理 ID 取消 |
| `terminalBackground` | `TerminalBackgrounder` | 按会话转移运行中终端 |

驱动以 `HistorySource.NativeID` 查本地对象，向外使用 `ID`。单次读取遵守 `context`，能给出部分结果时设 `Partial`。原生后端可另外实现 `StoredActivity`，核对未驻留会话的存储归属。读取沿用原生生命周期，避免为历史启动进程。驱动在绑定的 `Sink` 上提交 `TaskBackgrounded`、`TaskCompleted`、`SubagentSpawned` 或 `SubagentFinished`，分别携带 `Task` 或 `Subagent`。跨轮事件省略 `TurnID`，子代理终态用 `SubagentStatus`，取值 `completed`、`failed`、`cancelled`。Host 继续按连接代次过滤并使用已有事件载体。提供原生历史的驱动负责回放自己的记录。

同类驱动注册后可直接复用通用路由、Hub 与 FE。驱动声明 `subagentMessage` 并实现 `protocol.SubagentMessenger` 后，Host 按会话归属分派消息，驱动核对接收方属于该会话。Grok、Codex 和 DSH 已启用投递。Grok 还会逐条标记 `canMessage`，原生地址保留在 Host 内。详见[活动快照](activity.md)。

### 接入手动压缩

在驱动 `Info()` 中声明 `capri.Compact: true`，让 `Open` 返回的 Peer 实现 `protocol.Compactor`。`Compact(ctx, instructions)` 应响应取消并等到原生操作完成后返回。托管会话由 Manager 发布手动压缩的开始、终态和用量。原生终态可在 RPC 返回前通过 `Sink.Emit` 补充用量等细节。仅返回 RPC 结果也能使用同一流程。最小驱动见 `internal/server/http_compact_test.go`。

Pi 将非空说明传给原生 `compact.customInstructions`。Grok 通过已有会话 ID 绑定原生 Peer，由 Bridge 独占事件发布权，并把非空说明映射为 `_x.ai/compact_conversation` 的 `userContext`。Grok CLI 对说明的采纳取决于版本，本地隔离验证中 CLI 发给模型的请求未包含该说明。Codex、DSH 和 Antigravity CLI 都支持无参数的 `/compact`。

### Pi 的数据口径

Pi 的 `get_session_stats.contextUsage` 给出当前窗口占用。进程回收后使用已存窗口，旧记录可从当前分支最近一次有效回复和匹配的模型目录恢复。压缩后等待下一次有效回复。未提供窗口容量、分类或阈值时，相应比例和分项留空。

累计消耗包含其他分支、工具、压缩和摘要。输入包含普通输入、缓存读和写，推理 token 已计入输出。费用取 Pi 的美元总额，目录估算标为 `≈`。历史按模型统计时缺失归属的用量记入 `unknown`。模型和工具耗时取原生 `durationMs`，Pi 吞吐按有耗时的回复输出量除以相应请求总耗时。首 token 延迟从 Host 接收新回合到首个文本或思考片段计时，旧记录缺少该时间时留空。
