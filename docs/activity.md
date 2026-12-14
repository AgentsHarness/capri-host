# 会话活动快照

`POST /api/session/activity` 是只读请求。`sessionId` 为必填的不透明 ID，`cwd` 和 `runtimeId` 可用于核对目标。读取未驻留的原生历史须提供 `cwd`。Host 用实际会话归属选择驱动。缺 ID 返回 400，未知 ID、目录或运行时错配返回 404，读取期间绑定发生改变返回 409，全部读取能力关闭返回 422。访客无权访问返回 403。

```json
{"sessionId":"S","runtimeId":"worker","cwd":"/work"}
```

以下为包含一条游离提示的示例。任务和子代理可使用相同字符串作为操作 ID。

```json
{
  "ok": true,
  "result": {
    "sessionId": "S", "runtimeId": "worker",
    "tasks": {"state":"ok","complete":true,"at":1797000000100,"items":[
      {"sessionId":"S","taskId":"a","command":"npm test","running":true}
    ]},
    "subagents": {"state":"ok","complete":true,"at":1797000000120,"items":[
      {"parentSessionId":"S","subagentId":"a","childSessionId":"C","startedAtEpochMs":1797000000000,"turnCount":1,"toolCallCount":2}
    ]},
    "probe": {"state":"ok","complete":true,"at":1797000000180,"items":[{"taskId":"a"},{"taskId":"b","pid":124}]},
    "detached": [{"taskId":"b","pid":124}]
  }
}
```

## 权威范围与合并

每个来源单独记录结束时间 `at`（Unix 毫秒）。`ok`、`complete:true`、`items:[]` 表示本次读取成功且集合为空。`ok`、`complete:false` 可以补入有效行。`unsupported` 表示缺能力或当前无驻留注册表。`failed` 的 `reason` 为 `timeout` 或 `unavailable`，其余来源继续返回。Host 并行读取，两个注册表各限 4 秒，探测限 6 秒，单次 `lsof` 限 5 秒。相同运行时、会话、目录、原生来源和连接代次共享在途读取。一个请求断开时其他等待者仍可收到结果，下一轮重新采样。

| 来源 | 使用规则 |
| --- | --- |
| `tasks` | 注册表给出当前会话拥有的后台任务和可能短暂保留的已结束记录。运行项补入已有直播行或顶栏，显式 `running:false`、完成事件及确定的终止回执可收口。仅缺行、空表、部分结果或失败均不能证明任务完成。原生完整 `background_tasks` 事件可替换顶栏成员，截断事件只增改。 |
| `subagents` | 仅补运行项及进度。`subagent_finished` 结算，先到的终态等待较早页的派生记录。按 `subagentId` 取消，按 `childSessionId` 读历史。两者独立于任务 ID。 |
| `probe` | Grok 优先用完整的内存 `background_tasks`，否则按原生文件顺序保留带时间与缺时间的记录，用 `rewind_marker` 筛选存活时间线，批量检查仍有进程打开的本会话日志。缺少 `lsof` 时沿用 15 分钟内修改时间的近似值，省略 PID。仅用存活 ID 抑制重复 started 行。 |
| `detached` | 任务与探测都完整成功时才计算探测集合减去注册表全部已知 ID。缺字段保留上次提示，`[]` 清除提示。游离项只提供提示，禁止据此终止进程。 |

浏览器按所选设备、连接与切换代次、访客身份、运行时、会话和目录隔离结果。会话切换、重连、历史首屏、缺口恢复和活动期校正共用一次读取。新协议恢复会话后查询注册表，历史网络请求可并行。回放先等活动 ID，首帧上限 800 毫秒，迟到结果再修正重复行。运行子代理在回放之后合入。重建保留同会话已知的在跑项。较新的完成事件阻止在途旧快照重建运行项。活动期间每 10 秒校正，单个视图同时只等一轮。无活动时临时失败最多再试两轮，稳定空闲停发，新后台任务或子代理事件重新启动。断线、切换、卸载撤销轮询。

## 详情、控制与历史边界

列表只带公开摘要。任务详情使用 `POST /api/task-output {sessionId,cwd,taskId}`，原生文件输出上限 32 MiB。Grok 读取本会话存活时间线中的 `monitor_event` 和完成输出，有可信日志时优先读日志。仅接受本会话原生目录或其 `terminal/` 下的单链接普通 `.log` 文件，检查目录分量、链接和打开后的文件身份。转后台文件名可以是 `terminalId`。复制或分支继承的父日志路径、软链接、硬链接及失效路径仅允许回落到本会话时间线文本。缺少时间线任务时可查该会话的驻留注册表。探测和读取均不写入会话或工作区。

所有者的 `task-kill`、`terminal/background`、`subagent-cancel` 均携带原会话 ID，按独立能力开放。Grok 的任务终止和子代理取消先查目标注册表。旧客户端省略会话时兼容原生当前会话。终止检查 `killed`、`already_exited` 或 `not_found`，`clientUi` 通知模型，`teardown` 用于静默终止。原 URI、请求体和幂等键组成同一次写操作的重试，结果未知先读活动对账。`subagent/message` 沿用具名路径，当前驱动返回 422。实现要求见[驱动接入](runtimes.md)。

Hub 的访客 `status` 以 `guestActivity:true` 标识可转发本接口，只投影白名单会话对应的运行时和只读能力。无归属时隐去目录。Hub 重建请求体、强制绑定授权的 `sessionId` 和 `cwd`，在响应前复核授权，任务输出另核对任务 ID。探测与游离项只返回 ID，移除私有地址、PID 与文件路径。任务正文仅由该会话的详情请求按需读取。访客控制、旧的未绑定 `subagent/get` 和跨会话活动请求均返回 403。

`subagent_spawned` 直播、父历史回放、活动快照或旧注册表任一来源均可登记设备内的父子关系。`subagentId` 仅用于操作，只有 `childSessionId` 能授权子历史。授权只扩展到 `session-updates`，新访客请求带 `parentSessionId` 核验父关系，分页沿用同一绑定。跨父或未登记关系拒绝。旧客户端普通历史请求省略父 ID 时保留白名单夹定规则。历史响应含异会话 ID 时拒绝转发。Hub 重启后关系表由下一次授权父历史、快照或后续直播重新填充。

## 版本和请求量

`capabilityVersion >= 8` 时读取 `taskList`、`subagentList`、`taskProbe`，任一启用即可发快照。独立操作键为 `taskOutput`、`taskKill`、`subagentCancel`、`terminalBackground`、`subagentMessage`。缺键关闭，显式 `false` 所有版本优先。直连 `hello`、`status`、`runtimes` 与经 Hub 选定设备的 `status` 共用能力目录。握手待定、目录过期或运行时不可用时暂停。较早版本已握手的 Grok 可回退 `task-list`、`subagent/list-running` 和 `session-running-tasks`，访客旧 Hub 缺 `guestActivity` 时预先选择旧链。每轮只选一条链，403 和 422 均停止本次授权范围内的刷新。旧 FE 仍可用三个入口。wire v3 和事件表保留原约定。本阶段路由核对为 206 个方法与路径组合，其中 Grok 组 119 个，新增 1 个，5 个既有动作迁入通用分派。

在隔离临时目录使用模拟 Agent、持有打开日志的进程和真实 `lsof` 计数。以下按一次活动刷新统计，排除侧栏名册、显式控制和打开详情的读取。

| 组合 | 浏览器活动请求 | 上游 `task/list` | 上游 `subagent/list_running` | `lsof` |
| --- | ---: | ---: | ---: | ---: |
| v7，有存活日志 | 3 | 2 | 1 | 2 |
| v8，同一夹具 | 1 | 1 | 1 | 1 |

旧链无存活文件时两个上游注册表各查一次。新链使用内存快照或无候选日志时可省去 `lsof`。延迟探测并取消首请求，另外 12 个同作用域 HTTP 请求仍得到同一快照，每源各读一次。子代理缺数组时仅该源 `failed/unavailable`。错目录、错运行时、缺 ID、未知 ID 均未追加探测。空闲首读后 22 秒无周期请求。真实 `lsof` 加模拟 Agent 的重复问题回退夹具中，原生文件字节保持一致，四种越界或缺失日志只回本地监控文本，已回退任务 404，尾行截断时探测失败、任务成功、无游离差集。

## 浏览器和权限回归

Chrome 与临时 Grok CLI 1.0.112 连接本机模型端点。原生 `result.result.tasks` 含 `owner_session_id`、`task_id`、`command` 和 `start_time`，`result.result.subagents` 使用 `startedAtEpochMs`、`turnCount` 和 `toolCallCount`。直接后台、运行中转后台、跨轮子代理恢复、单次按需子历史和按父取消均通过。通知终止恰好一次模型提醒，静默终止零次。先终止再放行旧运行快照时终态保持，空闲后新任务触发下一轮单次校正。直播偶有 `agentAddress`，旧 Host 用真实地址调用消息接口得到 `ok:false` 和 `Method not found`，模型未收到消息。

授权访客仅收到直播、重启 Hub 后先读父历史、再次重启后先读快照且当前页缺少派生记录，三种顺序都只读到正确的子会话历史。真实 Grok 分叉后，继承的派生记录外层 ID 为分支 ID，内层 `parent_session_id` 仍指向源会话。重启 Hub 后只授权分支读取原子会话返回 403，只授权源会话返回 200，源会话 4 个 JSONL 文件字节一致。所有者直播带地址，访客已裁剪。授权日志按需可读，越权任务、日志、探测与控制均为 403。强制 403 后无旧链请求及下一轮重试。Grok 访客初次活动读取 1 次，Pi 为 0 次。旧组合下 Pi 曾有两次 422 和一次空探测。v7 Hub 配 v8 Host 和 v8 Hub 配 v7 Host 的旧 Grok 访客均只走三个旧入口，各一次 200。

版本 9 集成复测覆盖新版组合、v7 Host 配新版 Hub、新版 Host 配 v7 Hub。每组在 Chrome 中分别验证正常时序、首批状态延迟、末批状态延迟和历史回放延迟，共 12 组。各组均只加载一页历史。新版组合读取一次快照，两组兼容组合各读三个旧入口一次。访客初始回放由匹配当前设备、连接代次和访客身份的状态请求接手，晚到响应无法重启旧视图。

另用同一 Hub 连接两台本机隔离 Host，两个模拟 Agent 返回相同的会话 ID 和任务 ID。延迟 A 的响应，按 A → B → A → B 切换并打开任务日志，四次请求的目标和工作目录都与当前选择一致。列表保留两台设备各自的同名会话。
