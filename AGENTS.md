# AGENTS.md

`bb-hands` 是使用 Rust（Edition 2024）编写的单二进制代理程序，产物名为 `hand`，用于衔接本地 ACP 客户端与远程目标环境，并将提供给 Agent 的文件系统与命令执行工具指向目标环境。

## 核心角色与运行模式

`hand` 通过子命令承担三种角色：

- `hand left`：运行在本地主机，通过 `stdin`/`stdout` 向 ACP 客户端提供服务；负责连接目标后端、检测并自动部署对端右手、启动 `hand right` 并代理 ACP 消息。
- `hand right`：由左手在对端执行通道中启动，通过 `stdin`/`stdout` 与左手建立 `yamux` 多路复用连接。
- `hand mcp-bridge`：由 Agent 按 `stdio` MCP 协议启动的轻量转发进程，连接同机 Unix Domain Socket 并与多路复用隧道双向转发数据。

支持两种运行模式（由 profile 文件中的 `mode` 字段指定）：

- `mode = "local"`：Agent 在本地运行，左手通过注入 `hand mcp-bridge` 将右手内置的 `rmcp` 工具（`read`、`write`、`edit`、`grep`、`glob`、`bash`、`set_cwd`）提供给本地 Agent。
- `mode = "remote"`：Agent 在对端运行，左手改写会话建立请求中的 `cwd` 与宿主 `mcpServers`（支持 `stdio`、Streamable HTTP、旧版 HTTP+SSE），经反向 `yamux` 流将对端工具调用转发回本地左手执行。

## 代码结构

```text
Cargo.toml
.github/workflows/release.yml           # 四平台发布构建（Linux musl 静态链接与 macOS）
.agents/skills/bearbot-hands/SKILL.md   # 面向 bearbot 集成的使用说明
README.md                               # 使用说明与配置参考
DESIGN.md                               # 架构与协议设计说明
src/
├── main.rs                             # CLI 入口、日志初始化与 Tokio 运行时退出控制
├── config.rs                           # CLI 参数、Profile TOML、目标 URI 与附件路径解析
├── backend/
│   ├── mod.rs                          # Backend trait、ProbeInfo、RightStream 与 ensure_right_hand 部署编排
│   └── ssh.rs                          # SshBackend（russh / russh-sftp / ssh2-config，含 ProxyJump、ProxyCommand、ssh-agent、心跳保活）
├── mux.rs                              # yamux 多路复用会话、StreamHeader 与不超额缓冲的行读取
├── acp.rs                              # ACP NDJSON 代理（initialize 能力裁剪、会话建立请求改写与附件说明注入）
├── left.rs                             # 左手主流程、本地 Unix Domain Socket 监听与本地宿主 MCP 桥接（stdio / HTTP / SSE）
├── local_right.rs                      # local 模式远端连接自动重连管理器（LocalRightSupervisor）与本地 rmcp 代理（LocalRightMcpProxy）
├── right.rs                            # 右手主流程、控制流握手、对端 Agent 进程组管理与对端 Unix Domain Socket 路由
├── mcp_left.rs                         # 左手内置 rmcp 服务器（remote 模式 list_tools 聚合）与工具列表格式化
├── mcp_right.rs                        # 右手内置 rmcp 服务器（read / write / edit / grep / glob / bash / set_cwd / list_tools）
└── mcp_bridge.rs                       # mcp-bridge 子命令（stdio 与 Unix Domain Socket 双向转发）
tests/
└── e2e_ssh.rs                          # 基于真实 sshd 与子进程的端到端集成测试
```

实现现状说明：

- `DESIGN.md` 包含 `DockerBackend` 的规划设计；当前代码库中 `src/config.rs` 仅预留了 `docker://`、`--backend docker`、`--docker-host` 与 `BackendFile::Docker` 的解析占位，`src/backend/mod.rs` 对 `BackendConfig::Docker` 直接返回未实现错误，`Cargo.toml` 也尚未引入 Docker 相关依赖。

## 构建与测试命令

```bash
# 开发构建
cargo build

# 发布构建
cargo build --release

# Linux x86_64 静态链接构建（对应 release 工作流）
CARGO_PROFILE_RELEASE_LTO=thin \
CARGO_PROFILE_RELEASE_STRIP=symbols \
CC_x86_64_unknown_linux_musl=musl-gcc \
cargo build --release --locked --target x86_64-unknown-linux-musl

# 运行全部端到端测试
cargo test

# 运行单个端到端测试并显示输出
cargo test --test e2e_ssh <test_name> -- --nocapture
```

调试日志默认输出到 `stderr`（级别 `warn`），可通过 `RUST_LOG=debug` 查看 SSH 连接、部署与握手过程；对端右手的 `stderr` 输出会自动附加 `[right] ` 前缀转发到本地 `stderr`。

端到端测试运行前提（`tests/e2e_ssh.rs`）：

- 本机必须可用：`/usr/bin/sshd`、`/usr/lib/ssh/sftp-server` 或 `/usr/lib/openssh/sftp-server`、`ssh-keygen`、`ssh-agent`、`ssh-add`、`nc`、`python3`。

## 架构与编码约束

### 标准输入输出隔离

- `hand left` 的 `stdout` 专用于 ACP NDJSON 协议消息，日志与错误提示必须写入 `stderr`。
- `hand right` 的 `stdin` 与 `stdout` 专用于 `yamux` 二进制多路复用流，严禁向 `stdout` 输出任何日志、调试信息或文本。
- `hand mcp-bridge` 的 `stdin` 与 `stdout` 专用于 MCP JSON-RPC 数据流。

### 协议帧读取与流路由

- 每条新建 `yamux` 流的首行固定为以 `\n` 结尾的 `StreamHeader` JSON 行（`control`、`acp`、`mcp_right`、`mcp_left`），随后立即切换为原始协议字节流；Unix Domain Socket 连接首行同样携带单行路由标识。
- 读取首行路由头必须使用 `src/mux.rs` 中的 `read_line_unbuffered`，避免带缓冲的读取器提前预读并吞掉后续原始协议字节。
- `src/acp.rs` 仅改写 `initialize`（当 `strip_client_capabilities = true` 时清空 `clientCapabilities.fs` 与 `clientCapabilities.terminal`）以及 `session/new`、`session/load`、`session/fork`、`session/resume` 四类会话建立请求，其余消息原样透传。

### 对端右手自动部署

- `src/backend/mod.rs` 中的 `ensure_right_hand` 计算待部署二进制文件（默认 `std::env::current_exe()`，配置 `provision.remote_binary` 或 `--remote-binary` 时读取该文件）的 SHA-256 前 16 位十六进制字符作为 `<hash>`。
- 探测命令检查对端缓存目录（默认 `~/.cache/bb-hands`）是否存在可执行文件 `hand-<hash>`；不存在时经 SFTP 上传到 `<remote_bin_path>.tmp.<local_pid>`、赋予 `0755` 权限并原子重命名为目标路径。
- 缓存目录中历史版本的 `hand-<hash>` 文件不会被自动清理。
- 未指定 `remote_binary` 时会校验本机与对端的操作系统及 CPU 架构，不匹配时立即报错退出。

### 错误处理、断链检测与资源清理

- 遵循快速失败原则：认证失败、主机密钥校验失败、平台架构不匹配、透传环境变量缺失、附件路径缺失、初始连接超时或对端异常退出时，直接返回清晰错误并以非零状态码退出。`mode = "local"` 在初始握手成功后启用 `[reconnect]` 自动重连（默认 `max_attempts = 3`），重连成功后将网络断链错误与重试信息以 MCP `tools/call` 失败反馈给本地 Agent，全部重试失败则按旧行为非零退出。
- `SshBackend` 默认启用连接超时（`DEFAULT_CONNECT_TIMEOUT = 30s`）、心跳保活与不活动超时（`DEFAULT_KEEPALIVE_INTERVAL = 10s`、`DEFAULT_KEEPALIVE_MAX = 3`），优先采用 `ssh_config` 中的对应参数；断链原因通过 `DisconnectState` 与 `RightStream.closed` 汇总并上报。
- `src/main.rs` 末尾调用 `rt.shutdown_background()` 退出运行时，避免进程退出时阻塞在无法取消的 `tokio::io::stdin()` 后台读取线程上。
- 本地与对端的 Unix Domain Socket 均须设置 `0600` 权限并通过 `SocketGuard` 在退出时删除；对端临时附件目录通过 `DirGuard` 在退出时删除。
- 所有子进程必须设置 `kill_on_drop(true)`；对端 Agent 与右手 `bash` 工具运行在独立 Unix 进程组（`process_group(0)`）中，终止或超时时向整个进程组发送 `SIGKILL`。

### 依赖管理与静态链接

- Linux 发布产物（`x86_64-unknown-linux-musl`、`aarch64-unknown-linux-musl`）要求静态链接或 static-pie 链接（由 `.github/workflows/release.yml` 校验）；`reqwest` 关闭默认特性并使用 `rustls`。新增依赖时保持 musl 静态构建可用，避免引入依赖系统 OpenSSL 或 glibc 的原生库。
- 项目依赖版本较新（`rmcp 3.17`、`russh 0.67`、`russh-sftp 4`、`agent-client-protocol-schema 1.26`、`reqwest 0.13`、`yamux 0.14`），修改前以 `Cargo.lock` 与现有源码用法为准。

### 测试与文档同步

- 测试统一放在 `tests/e2e_ssh.rs`，通过真实 `sshd`、真实 SFTP、真实 `ssh-agent`、真实 HTTP/SSE MCP 服务与真实子进程覆盖生产入口，禁止使用模拟对象、伪造实现或绕过校验的测试手法。
- 禁止为了单元测试把仅有一处生产调用点的内部逻辑拆分为独立的顶层公开入口。
- 调整命令行参数、Profile 字段、协议行为或部署流程时，同步更新 `README.md`、`DESIGN.md` 与 `.agents/skills/bearbot-hands/SKILL.md`。
