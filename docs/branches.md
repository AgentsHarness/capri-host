# 会话分支、复制与回退

## 语义矩阵

表中的文件指工作区文件。创建会话时由提供者写入新的原生会话数据。所有轮次均指原生历史的存活分支。

| 动作与入口 | 提供者 | 新 ID | 目标历史边界 | 草稿 | 文件影响 | 撤销方式 |
| --- | --- | --- | --- | --- | --- | --- |
| `list` 历史提问 | Pi、Grok | 否 | 查询可选提问 | 保留 | 无 | 随时关闭 |
| `tree`、`/tree` | Pi | 否 | 查看各路径、当前叶和不可选节点 | 保留 | 无 | 随时关闭 |
| `clone`、`/clone` | Pi、Grok | 是 | 当前分支全部历史 | 无回填 | 无，共用目录 | 可切回源会话 |
| `/fork`、`/fork --no-worktree` | Grok | 是 | 复制当前分支全部历史 | 无回填 | 无，共用目录 | 可切回源会话 |
| `fork`、`/fork` 选择提问 | Pi | 是 | 沿该节点父链，截止所选提问之前 | 所选提问原文 | 无，共用目录 | 可切回源会话 |
| `fork` 逐消息或选择提问 | Grok | 是 | 包含所选提问和该轮回复 | 无回填 | 无，共用目录 | 可切回源会话 |
| `/rewind` 仅对话 | Grok | 否 | 原地移除所选轮及之后的对话 | 原生返回的提问 | 无 | 无自动撤销 |
| `/rewind` 仅文件 | Grok | 否 | 保留全部对话 | 保留 | 还原从所选轮起有快照的文件，可能写入或删除 | 无自动撤销 |
| `/rewind` 对话和文件 | Grok | 否 | 原地移除所选轮及之后的对话 | 原生返回的提问 | 同上 | 无自动撤销 |
| `/fork --worktree` | Grok | 是 | 整段复制 | 无回填 | 创建新工作树，`copyMode: dirty`，保留源目录 | 可切回源会话，工作树单独管理 |

## 三轮示例

源为 `问甲 → 答一 → 问甲 → 答二 → 压缩 → 问丙 → 答三`。每轮将同一文件从 `0` 依次改成 `1`、`2`、`3`。下表用回复序号代表完整问答，压缩标记不计轮次。各行从同一初始状态独立执行。

| 操作 | 选第一轮 | 选第二轮 | 选第三轮 | 原会话 | 文件 |
| --- | --- | --- | --- | --- | --- |
| Pi 分叉 | 空，草稿问甲 | 1，草稿问甲 | 1、2，草稿问丙 | 1、2、3 | 3 |
| Grok 分叉 | 1 | 1、2 | 1、2、3 | 1、2、3 | 3 |
| 完整复制 | 1、2、3 | 1、2、3 | 1、2、3 | 1、2、3 | 3 |
| 仅对话回退 | 空，草稿问甲 | 1，草稿问甲 | 1、2，草稿问丙 | 就地生效 | 3 |
| 仅文件回退 | 1、2、3 | 1、2、3 | 1、2、3 | 对话保留 | 分别为 0、1、2 |
| 对话和文件回退 | 空，草稿问甲 | 1，草稿问甲 | 1、2，草稿问丙 | 就地生效 | 分别为 0、1、2 |

## 用户入口与原生边界

在会话信息里选择复制、分叉、浏览树、原地回退或复制到新工作树。逐条回复的分叉动作使用该轮原生定位信息。只加载最后一页、实时消息还没有定位信息或旧历史无法可靠对齐时，打开完整的可选提问列表。双击 Esc 按能力依次选择回退、分叉选择器或树。已有输入可通过草稿暂存或取回入口保留。回退每次都要确认，包括曾保存过自动选择偏好的客户端。

- Pi 在私有副本上执行 RPC，按原生 `entryId` 找到用户消息的父节点。树中的叶来自打开副本前的源文件。核对文件头、工作目录、父链、消息和压缩摘要后，子文件的 `parentSession` 指回真实源文件。首轮分叉可只有会话头和设置。Pi v1 可按原文件顺序回放，每次迁移会重新生成节点 ID，须先完整复制，再在迁移后的副本上选点。v2 的旧 `hookMessage` 按原生迁移规则读取。
- Grok 依据 `updates.jsonl` 文件顺序应用回退标记，使用源 ID、目录、记录位置和完整提问摘要生成定位值。原生 `targetPromptIndex` 从 0 起，分叉包含该轮，回退从该轮开始移除。含压缩的历史截取前缀时，原生定点复制可能留下后续摘要。Bridge 先完整派生，核对新 ID、父会话和独立文件后，仅在子会话上执行 `conversation_only`，从下一轮起移除，再核对存活问答。原生追加日志可能保留已失效记录，恢复以应用回退标记后的历史为准。
- Grok 本地分页、分叉和后台活动先按同一文件序确定存活记录。旧日志中缺少时间戳的提问和回退标记仍参与截断。分页再将带时间戳的存活记录按事件时间和原始行号排序，生成连续 `msgSeq`。遇到缺失或乱序时间戳，用户从完整提问列表选择起点。全文件均缺时间戳的历史沿用原生 RPC 回放。
- 分页的行元数据和正文共用经过核验的文件描述符。历史、统计和任务角标的缓存校验文件身份、大小和修改时间。同名文件被替换时，预览和分叉起点随新正文一起更新。子会话的侧问从实际定位到的原生历史目录读取。计划和侧问文件出现符号链接或多重硬链接时忽略该项。主历史文件出现这些情况时，完整、轻量、目录和流式读取均返回 409，阻止原生透传再次打开该路径。
- 一次 Grok 提问可分成多条文本或图片记录。定位值覆盖整次提问，后续块变化也会使旧起点失效。分叉、派生工作树、读取回退点、执行回退及压缩后重建子会话前，Host 会核对现有原生日志和快照的文件归属，拒绝符号链接与多重硬链接。既有会话缺少可选日志时仍可读取原生历史。
- 文件快照覆盖从选中轮到末尾的变更。即使选中轮本身没有文件修改，也可能恢复后续轮的文件。Grok 会消耗已用快照。`copyMode: dirty` 的具体工作树形式由原生后端决定，可能是独立目录副本。

## HTTP 接口

以下均为 POST，成功返回 `{"ok":true,"result":...}`。每个请求都须传入源 `sessionId`。Host 按名册解析归属，核对随请求提供的运行时和目录。分支请求可附 `runtimeId` 和 `cwd`，回退请求必传这两项，带历史的工作树请求必传 `sourceCwd`，可附 `runtimeId`。ID 作为不透明值原样传回。每次写入使用独立 `Idempotency-Key`，同一次重试复用 URI、原始请求体和键。结果未知先核对名册、历史和受影响目录。直连和 Hub `root` 身份共享幂等结果。

### `/api/session/branch`

```json
{"sessionId":"source","runtimeId":"pi","cwd":"/project","action":"fork","entryId":"e2"}
```

| `action` | 能力 | 请求与 `result` |
| --- | --- | --- |
| `list` | `fork` | `messages[]` 含 `entryId`、`text` 和可选展示序号 `index`。预览最多 180 个 Unicode 字符 |
| `tree` | `branchTree` | `leafId` 和扁平 `tree[]`，每项含 `entryId`、`role`、`text`、`depth`、`leaf`、`forkable`，可附 `label` 和展示序号 `index`。只保留短预览和节点关系，工具仅显示名称 |
| `clone` | `clone` | 返回新 `sessionId`、`cwd`、`runtimeId` |
| `fork` | `fork` | 仅此动作携带 `entryId`，取自列表、可选树节点或历史信封 `branchEntryId`。除新会话字段外返回 `includesTurn`。为 `false` 时另给完整 `text` 回填草稿 |

新会话已创建但验证、登记或打开遇到问题时，客户端保留源视图并显示可核对的子 ID、目录和 `warning`。索引写入失败但已核实的子会话可用 `canReopen:true` 重新打开。切换失败也可按原 ID 再打开。恢复沿用同一子会话。

### `/api/session/rewind`

```json
{"sessionId":"source","runtimeId":"grok","cwd":"/project","action":"list"}
```

`result.points[]` 含绑定历史版本的 `entryId`、从 0 开始的展示序号 `index`、可选 `timestamp`、`summary` 及 `hasFileChanges`。使用本次查询的 `entryId`。分叉定位值和回退定位值分别取得。

```json
{"sessionId":"source","runtimeId":"grok","cwd":"/project","action":"preview","entryId":"point","mode":"all"}
```

`files_only` 和 `all` 需要设备 `workspace.gitWrite` 及文件预览。返回 `previewId`、`mode`、`targetPromptIndex`，非空时带 `cleanFiles[]`、`conflicts[{path,conflictType}]`。Host 核对原生快照、目录和文件的系统标识及文件内容，拒绝目录外路径、`.git`、符号链接和多重硬链接。外部变更或无法核实的内容需要另行确认。执行前重新预览，目录、文件或历史变化后需重选。同一路径换成内容相同的其他文件，旧预览也会失效。

```json
{"sessionId":"source","runtimeId":"grok","cwd":"/project","action":"execute","entryId":"point","mode":"all","confirmed":true,"previewId":"preview","confirmConflicts":true}
```

`conversation_only` 只需选点和 `confirmed:true`。文件模式还需匹配的 `previewId`，有冲突时必须另传 `confirmConflicts:true`。结果含 `mode`、`targetPromptIndex`，可带 `promptText`、核实后的 `revertedFiles[]` 和部分完成的 `warning`。仅已确认的对话变更触发 `session_rewound`。可能改写文件时通过 `git_head_changed` 的 `params.filesChanged`、`cwd` 刷新工作区。最后一次检查与原生写入之间仍可能有外部修改，多个文件和对话之间没有原子事务。遇到异常需核对实际内容。

### `/api/git/worktree/resume-session`

```json
{"sessionId":"source","runtimeId":"grok","sourceCwd":"/project","copyMode":"dirty"}
```

需要设备 `gitWrite`、`worktree` 和运行时 `worktreeResume`。沿用可选的 `worktreeType`、`restoreCode`、`gitRef`。核对源会话、原目录、`parentSessionId` 和目标目录后，按新 `sessionId`、`effectiveCwd` 打开，`worktreePath` 表示新工作树根目录。

## 能力、兼容与驱动接入

会话协议 v11 按驱动显式声明的能力和已实现的接口逐项开放操作。`forkIncludesTurn` 表示分叉包含所选轮，`forkCommandClones` 表示裸 `/fork` 沿用整段复制。`rewindConversation`、`rewindFiles`、`rewindAll` 分别授权三种回退。Codex、DSH 当前未声明这些操作。握手未完成、设备目录过期、访客或会话忙碌、待审批、压缩期间禁止写入。缺少能力声明时关闭对应操作。

历史兼容由驱动处理。Pi 和 Grok 按各自的原生记录恢复历史，Host 依据索引、名册或 `protocol.SessionIDMatcher` 解析归属。离线历史没有明确归属时，至多一个 `protocol.OpaqueSessionStore` 可以接管。多个驱动同时认领同一 ID 时返回 409。

普通驱动沿用 `Driver` 和 `Peer`，按需实现 `protocol.Brancher` 并声明各动作。驱动将原生查询结果投影为 `wire/session.BranchResult`，通过 `protocol.BranchResult.Data` 返回。`list` 提供 `BranchMessage` 预览列表，`tree` 提供扁平的 `BranchNode` 列表和 `leafId`。两种查询在没有记录时均返回空数组。创建操作须保护源文件和当前选中会话，返回可独立恢复的 `DiscoveredSession`，含按现有索引规则生成的公开 ID、独立 `NativeID`、相同 `Cwd`、独立的绝对路径 `File` 及实际正字节数 `Limit`。可用 `NativeHistory`、`NativeMetadata` 提供原生回放和校验。使用非文件存储的普通驱动需要先扩展 Host 索引和恢复契约。实现 `protocol.SessionStore` 的驱动自行管理名册、原生标识和生命周期，派生后 Host 核对子会话仍归同一驱动。原地回退和带历史工作树分别实现 `Rewinder`、`WorktreeResumer`，在提供者内部重新核实定位、权限范围、变更结果和恢复边界。

## 复现验证

在 Host 仓库运行 `go test ./...`。设置 `CAPRI_TEST_PI_BIN` 后运行 `go test ./internal/runtime -run TestPiNative -count=1`，用真实 Pi CLI 恢复临时原生历史。设置 `CAPRI_TEST_GROK_BIN` 后运行 `go test ./internal/acp -run TestGrokNativeBranches -count=1`，真实 Grok CLI 连接本机模拟模型，在隔离目录和临时 Git 仓库完成三轮写文件、压缩、分叉、重启恢复、工作树及回退。首中末轮组合回退、第二轮仅文件和第二轮仅对话各用独立源。最小驱动、原生拒绝、损坏回执、登记失败、权限和并发重试由测试夹具覆盖。

隔离 Chrome 从两次相同提问中选择第二次，Pi 子会话保留第一轮并回填第二问，Grok 子会话包含前两轮问答。逐字节核对 Pi 的一份和 Grok 的三份源 JSONL。文件回退取消后零写入，外部修改需单独确认。预览后换成软链接、硬链接或同内容的新文件均返回 409。重新预览并确认后，只恢复目标的原值或原先缺失的状态，旁边文件和仅文件回退的对话历史逐字节一致。
