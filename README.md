<p align="center">
  <img src="docs/brand/capri.png" width="72" alt="Capri">
</p>
<h1 align="center">Capri Host</h1>
<p align="center">
  <strong>在项目所在的电脑上运行多个 Agent，用一个浏览器管理它们。</strong>
</p>
<p align="center">
  <a href="https://agents.benins.cn/harness/">官网</a> ·
  <a href="https://github.com/AgentsHarness/capri-host/releases/latest">下载</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="docs/runtimes.md">运行时指南</a> ·
  <a href="docs/capri-protocol.md">开发协议</a>
</p>

**Capri 是轻量级的多 Agent 远程协作平台。** Host 是运行在你电脑上的执行端，已支持 **Pi、Grok Build、Codex、DeepSeek Harness、Antigravity CLI 和 OpenCode V2**。一个 Host 进程、一个端口就能同时提供网页和 API。本机使用无需另装前端、数据库或中继服务。

<p align="center">
  <img src="docs/screenshot.png" width="76%" alt="Codex 浅色主题：项目会话、并行子 Agent 与搜索防抖代码差异">
  <img src="docs/grok-tests.png" width="22%" alt="Grok 深色主题：在手机上检查测试输出和完成摘要">
  <br>
  <sub>左：Codex 主题 · 查看代码改动　｜　右：Grok 主题 · 跟进回归测试。实际界面，示例数据。</sub>
</p>

## 快速开始

### 1. 准备至少一款 Agent

先在目标电脑上安装 Agent，完成登录或模型配置，确认能在终端中独立运行。Capri 不附带模型，也不代替 Agent 的账号或 API 配置。

| 已支持的 Agent | Host 如何找到它 | 可以试试 |
| --- | --- | --- |
| **Pi** | 自动查找 `pi`，可用 `PI_BIN` 指定 | 查看原生会话树、从历史提问分叉、调用扩展命令 |
| **Grok Build** | 自动探测 `grok`，可用 `GROK_BIN` 指定 | 跟进子 Agent、管理后台任务、查看工作流 |
| **Codex** | 自动查找 `codex`，可用 `CAPRI_CODEX_BIN` 指定 | 搜索原生历史、审批命令和文件变更、引导运行中的任务 |
| **Antigravity CLI** | 自动查找 `agy`，可用 `CAPRI_AGY_BIN` 指定 | 继续原生会话、切换模型和思考档位、审批工具调用 |
| **DeepSeek Harness** | 自动查找 `dsh`，可用 `CAPRI_DSH_BIN` 指定 | 切换模型及推理强度、查看后台任务和子 Agent |
| **OpenCode V2** | 自动查找 `opencode`，可用 `CAPRI_OPENCODE_BIN` 指定 | 离线查看本机历史、切换工作模式、处理权限请求 |

Host 启动时或点击「设置 → Agent 运行时 → 刷新能力」时，自动查找并保存空缺的 CLI 路径。单项「探测」成功后立即保存，手填路径后点击「保存」。每个 Agent 可单独开关，关闭后保留路径和历史会话。替换路径后下次启动 Agent 进程时生效。Host 会自行添加 `acp`、`app-server` 或 `--profile acp` 参数。

### 2. 下载并启动 Host

在 [Releases](https://github.com/AgentsHarness/capri-host/releases/latest) 选择对应平台的包：

| 平台 | 下载与启动 |
| --- | --- |
| macOS 13+ · Apple Silicon | 选择 `Capri-…-macos.dmg` 或应用 ZIP，将 `Capri.app` 拖入「应用程序」，从菜单栏打开设置并启动 Host。 |
| Windows · amd64 / arm64 | 解压 `Capri-…-windows-….zip`，保留目录结构，运行顶层 `Capri.exe`。托盘应用负责管理 `bin/` 下的 Host。 |
| Linux / macOS · amd64 / arm64 | 解压对应的 `Capri-host-…-linux-….zip` 或 `Capri-host-…-darwin-….zip`，在终端运行 `./capri-host`。Intel Mac 选 `darwin-amd64`。 |

例如，已安装 Codex 的 macOS 或 Linux 用户可以在解压目录直接运行：

```bash
./capri-host
```

### 3. 发出第一条任务

打开 <http://localhost:8765>，选择 Agent 和一个你信任的工作目录，新建对话。可以先让它「阅读这个项目的入口，告诉我如何运行测试，先不要修改文件」。看到实时回复后，关掉网页再打开，仍可回到原会话。

> **执行权限**：Agent 使用它在这台电脑上的权限。Pi 默认沿用本机工具策略，如需逐次确认，请在运行时设置中选择「填入随包扩展」，保存并重启。详见 [Pi 工具审批](docs/runtimes.md#pi-工具审批)。

## 一台 Host，多个工作区

- **并行跑任务**：不同会话可以选择不同的 Agent，重新打开时仍使用原来的运行时。Host 优先复用 Agent 的原生会话和历史记录。
- **分开改代码**：仓库首次提交后，可在新对话中开启 Git worktree。每个任务使用独立工作树，按文件、代码块查看差异并暂存、提交。[会话分支、复制与回退](docs/branches.md)
- **离开网页也能继续**：浏览器断开不等于任务停止。只要 Host 和 Agent 仍在运行，重新连接就能同步输出、待审批请求与[后台活动](docs/activity.md)。退出 Host 会停止子进程。
- **按需占用资源**：最多保留两个空闲 Pi 进程，空闲满两分钟就回收。下次发送消息时恢复原会话，运行中或等待应答的任务不计入空闲名额。
- **保留各自的工具**：按当前 Agent 的能力提供模型、推理强度、消息队列、MCP、技能和工作流入口。[扩展与能力边界](docs/private-extensions.md)

## 三端架构与远程连接

```text
本机   浏览器（Host 内置 FE） ↔ Host :8765 ↔ 本机 Agent / 工作区
中继   浏览器（独立部署 FE）  ↔ 自建 Hub   ↔ Host × N ↔ 各自的 Agent / 工作区
```

[Capri FE](https://github.com/AgentsHarness/capri-fe) 负责展示与操作，Host 负责执行，Hub 负责设备配对和转发。**要使用中继，必须在自己的服务器上部署 [Capri Hub](https://github.com/AgentsHarness/capri-hub#部署中继)，并单独部署 FE。**

v1.0.10 使用会话协议 v14。本机直连只需更新 Host。通过中继使用时，请同步更新 Host、Hub 和独立部署的 FE，然后刷新浏览器。

1. 登录自建的 FE，在左上角点「添加 Host」，获取当前用户的 6 位配对码。
2. 在每台 Host 的设置中填入 Hub 地址和配对码。为同一账号下的每台设备设置不同的 `HOST_ID`，例如 `studio` 和 `build`。
3. Host 主动连接 Hub，无需对公网开放 `8765`。配对后回到 FE，选择设备即可。通过 Hub 查看历史时，默认先传对话和工具摘要，详情按需加载。

命令行部署可使用 `HUB_URL` 和 `HUB_PAIR_CODE`。首次配对成功后，Host 将配对凭据保存在 `CAPRI_HOME/hub.json`；后续保留 Hub 地址和设备标识即可，不要反复传入旧配对码。

## 配置与访问范围

默认配置文件是 `~/.capri-host/config.json`。**环境变量优先于文件**；如网页改动没有生效，请先检查启动环境。以下示例假设 `codex` 和 `dsh` 已在 PATH 中：

```json
{
  "bind": "127.0.0.1",
  "port": 8765,
  "host_id": "studio",
  "host_name": "Mac Studio",
  "default_runtime": "codex",
  "codex_bin": "codex",
  "dsh_bin": "dsh"
}
```

| 环境变量 | 用途 |
| --- | --- |
| `BIND` / `PORT` | 默认 `127.0.0.1:8765`。监听非回环地址时必须设置访问令牌，否则拒绝启动。 |
| `FE_TOKEN` | 保护本机接口。与 Hub 的同名令牌相互独立，不必相同。 |
| `CAPRI_HOME` | 配置与状态目录，默认 `~/.capri-host`。可用于隔离开发实例。 |
| `CAPRI_DEFAULT_RUNTIME` | 首选 `agy`、`pi`、`grok`、`codex`、`dsh` 或 `opencode`。浏览器已有的设备偏好优先。 |
| `HOST_ID` / `HOST_NAME` | 设备标识和显示名称。多台设备不要复用标识。 |
| `HUB_URL` / `HUB_PAIR_CODE` | 自建 Hub 地址和首次配对码。留空 Hub 地址即可仅使用本机模式。 |
| `HUB_QUIC` | 默认使用 WebSocket。设为 `1` 或在配置文件中设置 `"hub_quic": true` 后优先尝试 QUIC，连接失败时回退到 WebSocket。 |
| `HUB_QUIC_HOST` / `HUB_QUIC_PIN` | 分别指定 QUIC 目的地址和证书公钥指纹。旧配置中的 `HUB_QUIC_DISABLE=1` 会强制使用 WebSocket。 |
| `PROXY` / `NO_PROXY` | 出站代理与排除列表。可用 `AGENT_PROXY`、`HUB_PROXY` 分别控制两条连接。 |
| `CAPRI_WORKSPACE_READ_ONLY` / `CAPRI_WORKSPACE_OFFLINE` | 设为 `1` 分别限制工作区写入或 Git 同步。这些开关不限制 Agent 自己的工具权限。 |

在可信局域网直连时，请同时设置 `FE_TOKEN` 并限制访问来源。不要将 Host 端口直接暴露在公网。经 Hub 中继时浏览器使用 Hub 的用户凭据；切换到本机直连时可能需要另行输入 Host 的令牌。

## 从源码构建

需要 Go 1.26.2 或更高版本、Node.js 24 和前端 [package.json](https://github.com/AgentsHarness/capri-fe/blob/main/package.json) 指定的 pnpm。以下命令适用于全新工作目录：

```bash
git clone https://github.com/AgentsHarness/capri-hub.git acp-hub
git clone https://github.com/AgentsHarness/capri-fe.git acp-fe
git clone https://github.com/AgentsHarness/capri-host.git acp-host

cd acp-fe
pnpm install --frozen-lockfile
pnpm run build
cd ../acp-host
mkdir -p internal/server/web/dist
cp -R ../acp-fe/dist/. internal/server/web/dist/
go build -o capri-host ./cmd/capri-host
./capri-host
```

[go.mod](go.mod) 使用相邻的 `../acp-hub/wire` 共享协议，**只需要源码，不必启动 Hub**。Host 在编译时嵌入 [web/dist](internal/server/web.go)，前端改动后需重新构建并复制产物。

<details>
<summary>开发、验证与打包</summary>

- 运行 `go test ./...`。开发新 Agent 时，先看[会话协议](docs/capri-protocol.md)、[驱动接口](internal/protocol/runtime.go)和[注册入口](internal/adapters/builtin.go)。
- 完整本地出包需要 macOS 和 Xcode 工具，使用 [release-local.sh](scripts/release-local.sh) 的 `--build-only` 模式。[macOS 签名](packaging/macos/README.md) · [Windows 打包](packaging/windows/make-exes.sh)
- WSL 开发建议把仓库放在 Linux 文件系统中，保留 [.gitattributes](.gitattributes) 的换行规则。

</details>

[提交问题](https://github.com/AgentsHarness/capri-host/issues) 时请附操作系统、Host 与 Agent 版本、连接模式和复现步骤。分享日志前移除令牌、配对码及敏感路径。

[AgentsHarness](https://github.com/AgentsHarness) · [Capri FE](https://github.com/AgentsHarness/capri-fe) · [Capri Hub](https://github.com/AgentsHarness/capri-hub) · [Linux.do](https://linux.do) · [MITNC-1.0 许可](LICENSE)
