# 阶段 06 用量请求回放

## 结果

以 FE `f93d9a5`、Host `2135fa6`、Hub `8fcc3c8` 为改动前起点。固定脚本内的 8 个读取端点从 40 次降至 9 次，降幅 `(40−9)/40 = 77.5%`。其中 `session-stats` 从 18 次降至 5 次，降幅 72.2%。每格为优化前 → 优化后。路径省略 `/api/`，除 `status` 使用 GET 外均为 POST。

| 场景 | 端点 | FE 发起 | Host 执行 | 模拟 LiveStats 调用 | 历史文件读取 |
| --- | --- | ---: | ---: | ---: | ---: |
| 挂载后空闲 60 秒 | `session-stats` | 1 → 1 | 1 → 1 | 1 → 1 | 1 → 1 |
| 连续运行 60 秒 | `session-stats` | 12 → 0 | 12 → 0 | 12 → 0 | 11 → 0 |
| 回合结束 | `session-stats` | 1 → 1 | 1 → 1 | 1 → 1 | 1 → 1 |
| 手动压缩完成 | `session-stats` | 1 → 1 | 1 → 1 | 1 → 1 | 0 → 0 |
| 切会话 | `session-stats` | 2 → 1 | 2 → 1 | 2 → 1 | 1 → 1 |
| 重连 | `session-stats` | 1 → 1 | 1 → 1 | 1 → 1 | 0 → 0 |
| 重连，四次名册失效 | `sessions` | 4 → 2 | 4 → 2 | 0 → 0 | 0 → 0 |
| 设备用量打开三次 | `usage-report` | 3 → 1 | 3 → 1 | 0 → 0 | 6 → 2 |
| 同上，无额度能力 | `billing` | 3 → 0 | 3 → 0 | 0 → 0 | 0 → 0 |
| 会话用量打开三次 | `session/usage` | 3 → 1 | 3 → 1 | 3 → 1 | 0 → 0 |
| 会话摘要打开三次 | `session-info` | 3 → 0 | 3 → 0 | 0 → 0 | 0 → 0 |
| 同上，未展开明细 | `session/info` | 3 → 0 | 3 → 0 | 3 → 0 | 0 → 0 |
| 同上，复用握手 | `status` | 3 → 0 | 3 → 0 | 0 → 0 | 0 → 0 |
| 合计 | | **40 → 9** | **40 → 9** | **24 → 6** | **20 → 5** |

Host 使用 `[api-count]` 同一份路由计数，分别核对状态码、业务响应和事件。旧轨迹有 3 次 `billing` 返回 422 和 `ok:false`，其余 37 次读取成功。新轨迹 9 次读取均成功。GET `status` 核对设备 ID。回合收到 `done`，压缩收到 `auto_compact_completed`。另有 `admin_endpoints_test.go` 覆盖 HTTP 200 携带 `ok:false` 的模拟上游失败。

## 复测方法

FE 用 Vitest 假时钟，从 2026-12-01 00:00 UTC 开始，挂载实际统计条及三个弹窗，使用实际 store 和延迟 100 ms 的模拟 transport。两个普通会话 `a`、`b` 共用工作目录。运行中每 4 秒到达一次调用增量，每次输入 10、输出 2，共 15 次、180 token。随后触发回合收口、手动压缩完成通知、切换锚点并同时请求统计、重连 hello 并并发刷新四次名册。每步推进 1 秒。最后轮流打开设备用量、会话用量、会话信息各 200 ms，重复三轮。新版本断言终态前后累计都是 180，另有测试覆盖多个终态载体。

在已安装依赖的 `acp-fe` 根目录运行以下命令。旧版使用临时目录，显式打开旧计数断言。当前版本默认验证优化后的计数。

```sh
pnpm exec vitest run metricsReplay metricsRefresh
python3 - <<'PY'
import os, pathlib, shutil, subprocess, tempfile
src = pathlib.Path.cwd()
fixture = pathlib.Path('src/components/session/metricsReplay.test.tsx')
with tempfile.TemporaryDirectory() as tmp:
    dest = pathlib.Path(tmp)
    archive = subprocess.check_output(['git', 'archive', 'f93d9a5'])
    subprocess.run(['tar', '-xf', '-', '-C', tmp], input=archive, check=True)
    (dest / 'node_modules').symlink_to(src / 'node_modules', target_is_directory=True)
    shutil.copyfile(src / fixture, dest / fixture)
    subprocess.run(['pnpm', 'exec', 'vitest', 'run', 'metricsReplay'], cwd=tmp,
                   env={**os.environ, 'VITE_METRICS_BASELINE': '1'}, check=True)
PY
```

在 `acp-host` 根目录执行 `go test ./internal/server -run TestMetricsReplay -count=1 -v`。Host 测试独立重放两组读取轨迹，通过 `httptest` 调用实际路由和 Manager，两个会话各有一个临时文件，每个字节表示一次相同的调用。按假时钟对应的次序推进，旧版第一拍在 3 秒，其后每 5.1 秒一次。第一拍命中空闲缓存，每次设备报表读取两个文件。模拟 Peer 的 `RefreshStats` 计数代表上游调用入口，`NativeStats.Statistics` 计数代表实际读取夹具文件的次数，二者各下降 75%。

两层测试分别测量请求产生和执行成本。计数不含建会话、提示与压缩写入、历史加载、Git、任务、性能面板、网络重试或其他后台流量。切换和重连在 FE 侧用锚点和 hello 注入，历史与 Git 读取已替换。没有连接实际提供者、线上 Hub 或浏览器，也没有测量真实模型 RPC、磁盘字节、生产延迟和线上降幅。旧 Host、缺号、只提供窗口的运行时仍会触发补读。

## 刷新与可见延迟

下表以页面可见、在线、读取成功、历史已加载为条件。`R` 为一次完整读取耗时，FE 夹具为 100 ms。计时从事件到达 FE 或信息可读取时开始。消息在上游生成和网络投递的时间另计。

| 数据 | 刷新时机 | 可见延迟 |
| --- | --- | --- |
| 窗口及连续调用累计 | `usage` 或可用的 `session_status` 到达 | 本次状态更新，下一次渲染可见，无额外 HTTP 等待 |
| 基准与校正 | 挂载、切换、重连、恢复可见、模型切换、压缩及回合终态 | 通常 `R`。在途时合并后续失效，最后一次失效后至多 `2R`，夹具下 200 ms。同范围 1 秒内的重复初始化可复用已读结果 |
| 活跃但缺少可合并数据 | 活跃开始或最后一次有效增量、快照后 15 秒 | 15 秒加 `R`，夹具下约 15.1 秒。阈值取原 5 秒周期的三倍，允许工具间歇。缺少实时来源的耗时、工具步数等在终态校正，可能等待整个回合 |
| 空闲 | 成功后停表，失败 15 秒后重试一次 | 无事件的外部改动等待下一次恢复或显式读取。持续失败、离线或隐藏期间无固定上限 |
| 会话信息和窗口明细 | 摘要复用设备与名册，展开或打开上下文时读取明细 | 摘要同步显示，明细 `R`。无名册记录时依次读取摘要与明细，至多 `2R` |
| 会话用量、报表、额度 | 打开、切换报表时间窗或刷新，按作用域和参数合并 | 首次 `R`，成功快照可复用 5 秒，使用量事件或模型变化后重新取数。面板持续打开时保留该次查询结果 |
| 名册、MCP | 名册行补丁直接合并，结构失效单飞并保留一次尾随读取。MCP 在配置变化、面板使用和打开状态下重新连接时读取 | 名册节流窗口 400 ms，另加读取时间。MCP 按作用域和配置版本共享在途读取 |
| 设备性能 | 面板可见时拉取，每次成功后等 3 秒再取 | 下一次采样约 3 秒加 `R`，Host 的 CPU 采样窗口约 400 ms，包含在该端点的 `R` 中 |
