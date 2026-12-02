# Agent2API-sched-v3

> 基于开源项目 [`aimod-cc/Agent2API`](https://github.com/aimod-cc/Agent2API) 构建的 **Agent-to-API 多提供商聚合网关**：将多种 IDE / Agent / 订阅制与 API 账号统一暴露为兼容 OpenAI Chat Completions、Responses、Images 及 Anthropic Messages 接口的本地/容器化网关，内置无 IO 的高性能账户池调度器 (`llm-pool-scheduler`) 与模块化运行时治理引擎 (`GovernanceEngine`)。

## 核心特性

- **多协议入口与统一适配**：支持 OpenAI `/v1/chat/completions`、`/v1/responses`、`/v1/images/*` 与 Anthropic `/v1/messages` 等端点；内置适配与外部 WASM/脚本插件宿主隔离运行。
- **高并发无 IO 调度内核 (`llm-pool-scheduler`)**：
  - $O(1)$ Sticky 粘性快速路径与 $O(k)$ 随机采样负载均衡，避免千级账号池的全表扫描与锁竞争。
  - 原子级并发租约 (`ConcurrencyLease`)、四段式配额滞回 (`Full -> Throttle -> DrainOnly -> Exhausted`)、TTFT 首包救援、五态健康状态机与通道熔断 / WaveGuard。
- **模块化治理引擎 (`GovernanceEngine`)**：
  - 收拢自然日配额上限、滚动窗口份额调控、睡眠轮休、拟人化使用节律、健康退避、模型偷换门控与受限签名保护等 7 个无全局单例控制器。
  - 通过 SQLite `kv` 表支持 5 秒短 TTL 热更新，主配置键与历史兼容键平滑回退。
- **双部署形态**：复用核心网关库 `agent2api_server`，支持 headless CLI / systemd 服务（Linux 下启用 `tikv-jemallocator`）与多阶段构建 Docker 容器。

## 分层架构总览

```mermaid
flowchart TD
    Client["API Clients (OpenAI / Responses / Anthropic / Admin UI)"] --> Ingress["Ingress & Protocol Layer (api/*, core/protocol/*)"]
    Ingress --> Control["Scheduling & Pool Control Plane (llm-pool-scheduler, core/routing.rs, upstream/rotate.rs)"]
    Ingress --> Gov["GovernanceEngine (core/governance/*, KvHotConfig, core/beijing.rs)"]
    Control <--> Gov
    Control --> Exec["Upstream Execution Pipeline (upstream/provider_loop/*, upstream/usage/*, error_policy*)"]
    Exec --> Storage["SQLite WAL + Read Pool + RequestStats / AccountStore"]
    Gov -. "SettledUsageObserver & RefreshObserver" .- Storage
```

详细架构分层、依赖规则与请求生命周期请阅读 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

## 仓库目录结构

| 路径 | 说明 |
| --- | --- |
| `desktop-tauri/src-tauri/crates/llm-pool-scheduler` | 独立零 IO 多提供商账号池调度 crate（MIT OR Apache-2.0） |
| `desktop-tauri/src-tauri/server` | 核心网关库 `agent2api_server` 与 headless 服务二进制 `agent2api-server`（AGPL-3.0-only） |
| `desktop-tauri/ui` | 网关内置管理面板静态资源（由 headless 服务托管或编译期嵌入主题令牌） |
| `Agent2Providers/crates/provider-protocol` | 插件通信协议契约 crate（线上默认由 `Cargo.lock` 锁定 tag；本地联调可选覆盖） |
| `scripts/test.sh` | 本地可复现构建检查与单测/集成测试脚本 |
| `Dockerfile` / `Dockerfile.ci` | 多架构 Docker 构建与 CI Bookworm 运行镜像 |
| `.github/workflows/build-server.yml` | GitHub Actions 自动构建 `agent2api-server`、校验 ABI 并推送 GHCR / Release |
| `docs/` | 架构说明与治理配置迁移文档 |

## 快速开始

### 1. 环境要求

- Rust 工具链：MSRV `1.88+`（推荐 stable Rust 与 Cargo）
- C 工具链（用于编译 `rusqlite` `bundled` SQLite 与密码学依赖）

### 2. 本地编译检查与测试

使用仓库根目录的统一测试脚本（会临时挂载桌面壳占位桩并在退出时自动清理，不污染 `git status` 与 `Cargo.lock`）：

```bash
# 标准检查与测试（运行 agent2api-server --lib/--bins 检查 + scheduler 与 server 全量库测试）
./scripts/test.sh

# 离线模式验证（使用本地 Cargo 缓存与锁定的 Cargo.lock）
./scripts/test.sh --offline

# 本地联调仓库内 Agent2Providers/crates/provider-protocol 时显式开启覆盖
AGENT2API_USE_LOCAL_PROTOCOL=1 ./scripts/test.sh
```

> 说明：`desktop-tauri/src-tauri/server/Cargo.toml` 中通过 `--offline` / `--locked` 构建时遵循 `Cargo.lock`；如同时修改 `Agent2Providers/crates/provider-protocol`，请使用 `AGENT2API_USE_LOCAL_PROTOCOL=1` 而非直接改写 `Cargo.toml`。

### 3. Docker 构建与运行（Headless 服务）

```bash
# 多阶段构建（支持 linux/amd64 与 linux/arm64）
docker build -t agent2api-server:local .

# 运行容器
docker run -d \
  --name agent2api \
  -p 3065:3065 \
  -v agent2api-data:/data \
  agent2api-server:local

# 健康检查
curl -fsS http://127.0.0.1:3065/health
```

### 常用运行时环境变量

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `AGENT2API_HOST` | `0.0.0.0`（headless）/ `127.0.0.1`（桌面端） | 网关 HTTP 监听地址 |
| `AGENT2API_PROXY_PORT` | `3065` | 主监听端口（转发与管理面共用，除非拆出面板端口） |
| `AGENT2API_PANEL_PORT` | 未设置 | 可选：将管理界面与 `/api/*` 隔离到独立端口，公网仅映射主端口 |
| `AGENT2API_PROXY_HOME` | 进程工作目录 / 容器 `/data` | SQLite 数据库、配置与日志根目录 |
| `AGENT2API_UI_DIR` | `ui/`（容器内 `/app/ui`） | 管理面板静态文件目录 |
| `AGENT2API_ADMIN_USER` / `AGENT2API_ADMIN_PASSWORD` / `AGENT2API_ADMIN_PASSWORD_HASH` | 未设置 | 预置管理员账号（`bcrypt` 哈希优先于明文密码） |
| `AGENT2API_ALLOW_NO_KEY` | `0` | 设为 `1` 允许未配置网关 API Key 时放行（仅限受信内网） |
| `AGENT2API_CAPTCHA_ENABLED` | `1`（容器内） | 登录页人机验证开关，`0` 关闭 |
| `AGENT2API_SELF_UPDATE` | `1`（容器内） | 容器内面板一键原地升级开关（裸机 / systemd 部署保持关闭） |
| `AGENT2API_VERBOSE` | 未设置 | 设为 `1` 开启详细调试日志 |
| `AGENT2API_IMAGE_CACHE_MB` / `AGENT2API_IMAGE_COMPRESS_CACHE_MB` | `128` | 生图缓存与会话压缩图片内存上限（MiB，范围 `8..4096`） |

## 延伸文档

- [系统架构与分层设计](docs/ARCHITECTURE.md)
- [治理引擎配置与旧键兼容迁移指南](docs/GOVERNANCE_AND_MIGRATION.md)

## 许可与致谢

- 上游基础项目：[`aimod-cc/Agent2API`](https://github.com/aimod-cc/Agent2API)
- 核心网关 `agent2api-server` 采用 [`AGPL-3.0-only`](LICENSE) 许可协议。
- 独立调度库 `llm-pool-scheduler` 采用 `MIT OR Apache-2.0` 双许可。
