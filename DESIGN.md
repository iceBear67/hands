# `bb-hands` (`hand`) 设计文档

## 1. 整体架构

`hand` 是一个单一 Rust 可执行文件，根据启动子命令承担以下三种角色之一：

- **左手（`hand left`）**：运行在本地主机，面向本地 ACP 客户端（编辑器、终端或编排脚本）提供标准输入输出（stdio）ACP 服务；通过统一的目标后端抽象（`Backend`，内置支持 SSH 服务器与 Docker 容器，并可扩展至其他隔离执行环境）连接目标环境，在目标环境缺失右手时自动完成部署，启动右手进程并拦截转发 ACP 消息。
- **右手（`hand right`）**：由左手通过目标后端的执行通道在目标环境内启动，通过标准输入输出与左手建立 `yamux` 多路复用连接；在本地 Agent 模式下对外提供目标环境的文件操作与命令行执行 MCP 工具，在远程 Agent 模式下负责启动并管理目标环境内的 Agent 进程，同时将目标环境 Agent 对本地宿主 MCP 服务器的调用通过多路复用隧道转发回左手。
- **标准输入输出 MCP 桥接器（`hand mcp-bridge`）**：轻量的短生命周期子进程，由 ACP Agent 按标准 `stdio` MCP 协议启动，连接同机左手或右手监听的 Unix Domain Socket，将标准输入输出数据流双向转发至多路复用隧道。

### 1.1 模式一：Agent 在本地（`mode = "local"`）

```mermaid
flowchart LR
    Client["本地 ACP 客户端"] <-->|"ACP (stdio)"| Left["左手 (hand left)"]
    Left <-->|"ACP (stdio)"| LocalAgent["本地 Agent (已移除内置文件/命令工具)"]
    LocalAgent <-->|"MCP (stdio)"| Bridge["hand mcp-bridge"]
    Bridge <-->|"Unix Socket"| Left
    Left <==>|"Backend exec + yamux (control / mcp_right)"| Right["右手 (hand right)"]
    Right --> RightMCP["右手 MCP 服务器 (read/write/edit/grep/glob/bash)"]
    RightMCP --> TargetFS["目标环境文件系统与命令行 (SSH 主机 / Docker 容器)"]
```

1. 左手读取 profile 与命令行参数，构造并连接对应后端实例（如 SSH 或 Docker），确认目标环境存在与当前版本匹配的右手二进制（不存在时调用后端部署方法自动上传），随后启动目标环境内的 `hand right` 并建立 `yamux` 连接。
2. 左手通过 `control` 流告知右手当前为 `local` 模式、目标工作目录以及启用的远程工具列表。
3. 左手按 profile 配置在本地启动目标 Agent 进程（命令行参数中关闭内置的文件读写与命令执行工具），并创建本地临时 Unix Domain Socket。
4. 左手转发 `initialize` 请求，默认清除 `clientCapabilities.fs` 与 `clientCapabilities.terminal`，防止本地 Agent 通过 ACP 客户端能力回调本地文件系统或本地终端。
5. 当收到会话建立请求（`session/new`、`session/load`、`session/fork`、`session/resume`）时，左手保留本地客户端原本传入的 `mcpServers`，在列表中追加指向右手 MCP 服务器的 `McpServer::Stdio` 配置（命令为本地 `hand mcp-bridge --socket <left_sock> --route right`），并在 `systemPrompt` 中追加该 MCP 服务器名称与 `list_tools` 说明。
6. 本地 Agent 调用远程工具时，`hand mcp-bridge` 连接左手 Unix Domain Socket，左手通过本地 `rmcp` 代理（`local_right.rs`）转发到 `mcp_right` `yamux` 流上的右手内置 `rmcp` 服务器。若运行期间远端连接意外断开，左手保持本地 UDS 与 `hand mcp-bridge` 会话不断开并按 `[reconnect]` 配置指数退避自动重连（恢复最近一次 `set_cwd` 目录）；重连成功后，将断链网络错误与重试结果以 `tools/call` 失败（`isError: true`）反馈给本地 Agent；若重试全部失败，则终止本地 Agent 并以非零状态码退出。

### 1.2 模式二：Agent 在目标环境（`mode = "remote"`）

```mermaid
flowchart LR
    Client["本地 ACP 客户端"] <-->|"ACP (stdio)"| Left["左手 (hand left)"]
    Left <==>|"Backend exec + yamux (control / acp / mcp_left)"| Right["右手 (hand right)"]
    Right <-->|"ACP (stdio)"| RemoteAgent["目标环境 Agent (自带环境变量与目标工具)"]
    RemoteAgent <-->|"MCP (stdio)"| RBridge["目标环境 hand mcp-bridge"]
    RBridge <-->|"Unix Socket"| Right
    Left --> LeftMCP["左手 MCP 桥接服务 (宿主 MCP 服务器)"]
    LeftMCP <-->|"stdio / HTTP / SSE"| HostMCP["本地宿主 MCP 服务器"]
```

1. 左手读取 profile 与命令行参数，建立后端连接，完成右手检测与部署，启动目标环境内的 `hand right` 并建立 `yamux` 连接。
2. 左手通过 `control` 流向右手发送 `remote` 模式初始化指令，包含目标环境内 Agent 的可执行文件路径、启动参数、环境变量表以及工作目录。
3. 右手创建目标环境临时 Unix Domain Socket，以指定环境变量与工作目录启动目标 Agent 子进程，并在 `control` 响应中返回右手自身的二进制路径与 Unix Domain Socket 路径。
4. 左手打开一条 `acp` 类型的 `yamux` 流，右手将该流与目标 Agent 的标准输入输出直接双向对接。
5. 左手转发 `initialize` 请求，清除 `clientCapabilities.fs` 与 `clientCapabilities.terminal`，使目标 Agent 使用自身在目标环境内的文件系统与命令工具。
6. 当收到会话建立请求（`session/new`、`session/load`、`session/fork`、`session/resume`）时：
   - 若 profile 或命令行指定了目标工作目录，左手将请求中的 `cwd` 替换为目标工作目录。
   - 左手记录请求中传入的所有宿主 `mcpServers`（支持 `stdio`、`http`、`sse` 三种传输类型），为每一项分配唯一路由标识并存入 `LeftMcpRegistry`。
   - 左手将请求中的每一项 `mcpServers` 改写为 `McpServer::Stdio`，保留原始 `name`，命令指向右手返回的 `<remote_hand_bin> mcp-bridge --socket <remote_sock> --route left:<route_id>`。
   - 左手同时为该会话注入提供 `list_tools` 的 `hand` 自身 MCP 服务器（默认名称取 `[remote_mcp].server_name` 即 `"remote"`，若与宿主服务器重名则顺延为 `"remote-1"` 等），并在 `systemPrompt` 中追加全部桥接宿主 MCP 服务器名称、`hand` 服务器名称及 `list_tools` 说明。
7. 目标 Agent 调用宿主 MCP 工具时，目标环境内的 `hand mcp-bridge` 连接右手 Unix Domain Socket，右手向左手反向打开一条 `mcp_left` 类型的 `yamux` 流，左手按路由标识调度对应的本地宿主 MCP 服务器完成调用。

### 1.3 两只手的 MCP 服务器职责划分

每只手均内置 MCP 服务模块，实际提供的内容由角色与运行模式决定：

| 角色 | 生效模式 | 对外提供的内容 | 实现方式 |
| :--- | :--- | :--- | :--- |
| 右手 MCP 服务器 | `local` 模式 | 目标环境的 `read`、`write`、`edit`、`grep`、`glob`、`bash`、`set_cwd` 与 `list_tools` 工具 | `rmcp` 服务器直接运行在 `yamux` 流之上 |
| 左手 MCP 服务器 | `remote` 模式 | 会话建立阶段记录的本地宿主 `mcpServers` 桥接，以及汇总宿主与自身工具的 `list_tools` | 宿主服务按传输类型桥接本地 `stdio` 子进程、Streamable HTTP 或 SSE；`list_tools` 由运行在 `yamux` 流之上的 `rmcp` 服务器提供 |

最终提供给 Agent 的文件系统与命令行工具全部指向目标环境：在 `local` 模式下通过右手 MCP 服务器提供；在 `remote` 模式下由目标环境内的 Agent 直接执行，左手仅桥接宿主 MCP 服务器，不提供本地文件系统或本地命令行工具。

---

## 2. 配置文件（Profile）与命令行接口

### 2.1 命令行接口

```text
# 启动左手（面向 ACP 客户端）
hand left --profile <路径或名称> [<target>] \
  [--backend <ssh|docker>] \
  [--cwd <目标工作目录>] \
  [--env KEY=VALUE]... \
  [--attach <文件或目录路径>]... \
  [--remote-binary <目标平台右手二进制路径>] \
  [--remote-cache-dir <目标缓存目录>] \
  # SSH 后端覆盖参数
  [--port <端口>] \
  [--user <用户名>] \
  [--identity <私钥路径>] \
  [--ssh-config <ssh_config路径>] \
  # Docker 后端覆盖参数
  [--docker-host <Docker Engine 地址>]

# 启动右手（由左手通过后端执行通道自动调用）
hand right

# 启动 MCP stdio 桥接进程（由 Agent 按 mcpServers 配置自动调用）
hand mcp-bridge --socket <unix_socket_path> --route <route>
```

`--profile` 参数的解析规则：
- 若传入值包含路径分隔符或以 `.toml` 结尾，直接按文件路径读取。
- 否则视为配置名称，从 `~/.config/bb-hands/profiles/<name>.toml` 读取。

`<target>` 与后端选择规则：
- 支持显式 URI 前缀：`ssh://[user@]<host>[:port]` 选中 SSH 后端，`docker://[user@]<container>` 选中 Docker 后端。
- 未携带 URI 前缀时，优先遵循 `--backend` 参数，其次读取 profile 中的 `[backend].type`，均未指定时默认为 `ssh`。
- 省略 `<target>` 时直接使用 profile 中的 `[backend]` 配置；命令行参数优先覆盖 profile 同名字段。

### 2.2 Profile 配置结构（TOML）

```toml
# 必填："local" 或 "remote"
mode = "local"

# 可选：通用部署参数（适用于全部后端）
[provision]
remote_cache_dir = "~/.cache/bb-hands"      # 目标环境右手二进制缓存目录（"~" 按目标环境 ${HOME:-/tmp} 展开）
remote_binary = ""                          # 可选：跨平台或跨发行版部署时指定预编译的目标平台 hand 二进制路径

# 可选：默认目标后端配置（也可完全通过命令行传入），按 type 区分后端类型
[backend]
type = "ssh"                                # "ssh" 或 "docker"
target = "devbox"                           # [ssh] user@host 或 ssh_config 中的 Host 别名
port = 22                                   # [ssh] 可选
user = "dev"                                # [ssh / docker] 可选
identity_file = "~/.ssh/id_ed25519"         # [ssh] 可选
ssh_config = "~/.ssh/config"                # [ssh] 可选，默认 ~/.ssh/config
strict_host_key = true                      # [ssh] 默认 true，校验 known_hosts

# Docker 后端示例：
# [backend]
# type = "docker"
# container = "my-dev-container"            # [docker] 运行中的容器名称或容器 ID
# docker_host = ""                          # [docker] 可选，默认读取 DOCKER_HOST 或 /var/run/docker.sock
# user = "vscode"                           # [docker] 可选，容器内执行进程使用的用户

# 必填：Agent 启动配置
[agent]
command = "claude-code-acp"                 # local 模式为本地命令，remote 模式为目标环境命令
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]
cwd = "/workspaces/my-repo"                 # 目标工作目录（可选，也可通过 --cwd 传入）
strip_client_capabilities = true            # 默认 true，屏蔽 ACP clientCapabilities.fs 与 terminal
env_passthrough = ["ANTHROPIC_API_KEY"]     # 从左手当前环境变量中透传的变量名列表，缺失时立即报错终止

[agent.env]
# 静态环境变量，local 模式注入本地 Agent，remote 模式注入目标环境 Agent
ANTHROPIC_BASE_URL = "https://api.example.com"

# 可选：仅 local 模式生效，配置右手 MCP 服务器
[remote_mcp]
server_name = "remote"                      # 注入到 mcpServers 的名称，默认 "remote"
shell = ["/bin/bash", "-c"]                 # bash 工具使用的命令解释器，默认 ["/bin/bash", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash", "set_cwd"]

# 可选：仅 local 模式生效，配置远端断链自动重连（max_attempts = 0 禁用自动重连）
[reconnect]
max_attempts = 3                            # 每次断链最大重连次数，默认 3
initial_delay_ms = 500                      # 首次重试等待毫秒数，默认 500
max_delay_ms = 5000                         # 指数退避上限毫秒数，默认 5000
```

### 2.3 典型使用场景配置示例

#### 场景一：脚本初始化 GitHub Workspace（本地 Agent + SSH 后端）

profile 文件 `github-workspace.toml` 仅声明本地 Agent 启动方式，不固定目标连接信息：

```toml
mode = "local"

[agent]
command = "claude-code-acp"
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]
env_passthrough = ["ANTHROPIC_API_KEY"]

[remote_mcp]
server_name = "remote"
tools = ["read", "write", "edit", "grep", "glob", "bash", "set_cwd"]
```

初始化脚本生成临时 SSH 配置后启动左手：

```bash
hand left \
  --profile ./github-workspace.toml \
  --ssh-config /tmp/codespace.ssh_config \
  --cwd /workspaces/project \
  ssh://cs-project-host
```

#### 场景二：公司远程开发机（远程 Agent + SSH 后端）

开发机已预装 Agent，profile 文件 `~/.config/bb-hands/profiles/company-devbox.toml` 声明 SSH 后端与远程启动参数：

```toml
mode = "remote"

[backend]
type = "ssh"
target = "company-devbox"

[agent]
command = "/opt/internal-agent/bin/agent"
args = ["--acp"]
cwd = "/home/dev/workspace/service"

[agent.env]
HTTPS_PROXY = "http://127.0.0.1:7890"
INTERNAL_ENV = "staging"
```

ACP 客户端直接执行：

```bash
hand left --profile company-devbox
```

#### 场景三：本地 Agent 对接 Docker 开发容器（本地 Agent + Docker 后端）

profile 文件 `~/.config/bb-hands/profiles/docker-claude.toml` 配置本地 Agent 并复用静态链接的 Linux `hand` 二进制：

```toml
mode = "local"

[provision]
remote_binary = "~/.local/share/bb-hands/hand-linux-x86_64-musl"

[agent]
command = "claude-code-acp"
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]
env_passthrough = ["ANTHROPIC_API_KEY"]

[remote_mcp]
server_name = "remote"
shell = ["/bin/sh", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash", "set_cwd"]
```

接入任意运行中的开发容器：

```bash
hand left --profile docker-claude docker://dev@my-project-container --cwd /workspace
```

---

## 3. 多后端抽象与右手自动部署（Provision）

### 3.1 统一后端接口（`Backend` Trait）

上层协议（`yamux` 多路复用、ACP 代理、左右手 MCP 服务）完全不感知底层连接形态，左手仅通过 `Backend` trait 与目标环境交互：

```rust
pub struct ProbeInfo {
    /// 目标环境操作系统（例如 "Linux"、"Darwin"）
    pub os: String,
    /// 目标环境 CPU 架构（例如 "x86_64"、"aarch64"）
    pub arch: String,
    /// 目标环境内展开后的右手可执行文件绝对路径
    pub remote_bin_path: String,
    /// 该路径是否已存在且具备可执行权限
    pub exists: bool,
}

pub trait AsyncReadWrite: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite + ?Sized> AsyncReadWrite for T {}

pub struct RightStream {
    /// 对接右手进程 stdin/stdout 的全双工字节流，供 yamux 建立多路复用连接
    pub io: Box<dyn AsyncReadWrite + Unpin + Send>,
    /// 对接右手进程 stderr 的可读流，由左手转发至本地 stderr
    pub stderr: Box<dyn AsyncRead + Unpin + Send>,
}

#[async_trait]
pub trait Backend: Send + Sync {
    /// 探测目标环境平台架构，并确认内容寻址路径下的右手二进制是否存在
    async fn probe(&self, cache_dir: &str, hash: &str) -> anyhow::Result<ProbeInfo>;

    /// 将本地待部署的 hand 二进制原子写入目标环境的 remote_bin_path 并赋予 0755 权限
    async fn provision(&self, local_bin: &Path, remote_bin_path: &str) -> anyhow::Result<()>;

    /// 将本地附件文件或目录上传至目标环境的 remote_dir，保持原始名称并返回目标路径列表
    async fn upload_attachments(
        &self,
        attachments: &[AttachmentSpec],
        remote_dir: &str,
    ) -> anyhow::Result<Vec<ResolvedAttachment>>;

    /// 在目标环境中执行 `<remote_bin_path> right`，返回用于 yamux 的标准输入输出流与标准错误流
    async fn spawn_right(&self, remote_bin_path: &str) -> anyhow::Result<RightStream>;
}
```

### 3.2 通用内容寻址部署编排（`ensure_right_hand`）

部署决策逻辑在 `backend/mod.rs` 中统一实现，对全部后端一致生效：

1. **计算摘要**：读取待部署二进制（默认 `std::env::current_exe()`，配置了 `provision.remote_binary` 时读取指定文件），计算 SHA-256 摘要并取前 16 位十六进制字符作为 `<hash>`，目标文件名固定为 `hand-<hash>`。
2. **环境探测**：调用 `backend.probe(cache_dir, &hash)`。通用 POSIX 探测命令统一为：
   ```sh
   sh -c 'case "$1" in "~/"*) d="${HOME:-/tmp}/${1#\~/}";; *) d="$1";; esac; p="$d/hand-$2"; printf "%s %s " "$(uname -s)" "$(uname -m)"; if [ -x "$p" ]; then printf "OK %s\n" "$p"; else mkdir -p "$d" && printf "MISSING %s\n" "$p"; fi' _ "<cache_dir>" "<hash>"
   ```
   单次调用即可返回目标操作系统、CPU 架构、展开后的绝对路径以及存在状态，无需依赖目标环境安装 `sha256sum`。
3. **架构校验**：当直接复制本机自身可执行文件（未指定 `remote_binary`）时，将探测返回的 `(os, arch)` 与本机编译目标（`std::env::consts::OS`、`std::env::consts::ARCH`，并对 `arm64`/`aarch64`、`Darwin`/`macos` 做名称统一）进行比对；不匹配时立即报错终止，提示通过 `provision.remote_binary` 提供目标平台二进制。跨 Linux 发行版或接入精简容器（如 Alpine）时，推荐使用静态链接的 `musl` 构建产物作为 `remote_binary`。
4. **按需部署**：`exists == true` 时直接返回 `remote_bin_path`；`exists == false` 时调用 `backend.provision(local_bin, &remote_bin_path)` 完成原子上传与赋权。

### 3.3 SSH 后端实现（`SshBackend`）

基于 `russh`、`russh-sftp` 与 `ssh2-config` 在纯 Rust 异步运行时内实现：

1. **连接建立**：
   - 解析 `~/.ssh/config`（或 `--ssh-config` 指定文件），提取 `HostName`、`Port`、`User`、`IdentityFile`、`ProxyJump`、`ProxyCommand`、`IdentityAgent`。
   - 存在 `ProxyCommand` 时启动代理命令并通过其标准输入输出调用 `russh::client::connect_stream`；存在 `ProxyJump` 时递归连接跳板机并打开 `direct-tcpip` 通道传入 `connect_stream`；直接连接时使用 `russh::client::connect`。
   - 默认校验 `~/.ssh/known_hosts`，不通过时立即报错退出。
   - 依次尝试 SSH Agent（`SSH_AUTH_SOCK` / `IdentityAgent`）与私钥文件认证，全部失败时立即报错退出。
   - 启用 SSH 心跳保活（`keepalive_interval`），链路中断时快速报错退出。
2. **`probe`**：在 `russh` 会话上打开新 `session` 通道执行通用探测命令，解析标准输出构造 `ProbeInfo`。
3. **`provision`**：在已建立的 `russh` 会话上打开通道并请求 `sftp` 子系统，创建 `russh_sftp::client::SftpSession`，分块上传至 `<remote_bin_path>.tmp.<local_pid>`，设置权限 `0o755`，随后通过 SFTP 原子重命名为 `<remote_bin_path>`（若并发部署导致目标已存在则验证后清理临时文件），最后关闭 SFTP 通道。
4. **`upload_attachments`**：复用单条 `SftpSession` 在目标环境创建权限为 `0o700` 的独立临时目录，递归上传全部附件文件与目录，保留原始文件与目录名称（存在同名冲突时使用序号子目录隔离），并在遍历目录时检测符号链接环。
5. **`spawn_right`**：打开 SSH `session` 通道执行 `<remote_bin_path> right`，将 SSH 通道主数据流封装为 `RightStream.io`，将扩展数据流（`stderr`）封装为 `RightStream.stderr`。

### 3.4 Docker 后端实现（`DockerBackend`）

基于 `bollard`（Docker Engine API 异步客户端）与 `tar` 实现，不依赖外部 `docker` 命令行工具，也不依赖容器内安装 `sftp` 或 `tar`：

1. **连接建立**：
   - 根据 `docker_host`（优先配置文件与命令行，其次环境变量 `DOCKER_HOST`，默认本地 `/var/run/docker.sock`）初始化 `bollard::Docker` 客户端。
   - 调用 `inspect_container` 校验目标容器存在且处于 `running` 状态；容器不存在或未运行时立即报错终止。
2. **`probe`**：调用 `create_exec` 与 `start_exec` 在容器内以配置的 `user` 执行通用探测命令，读取标准输出构造 `ProbeInfo`。
3. **`provision`**：
   - 使用 `tar` crate 将 `local_bin` 打包为单条目归档流，条目名为 `hand-<hash>.tmp.<local_pid>`，文件权限头设为 `0o755`。
   - 调用 Docker Engine `upload_to_container` API（`PUT /containers/{id}/archive`）将归档上传并解压至 `remote_bin_path` 的父目录。
   - 通过容器 `exec` 执行 `mv -f <tmp> <remote_bin_path>` 完成原子就位（若存在并发重命名竞争则校验目标文件可执行性并删除临时文件）。
4. **`spawn_right`**：
   - 调用 `create_exec`（`cmd: [remote_bin_path, "right"]`、`attach_stdin: true`、`attach_stdout: true`、`attach_stderr: true`、`tty: false`、`user`）与 `start_exec`。
   - 禁用 `tty` 以确保 Docker 按 8 字节帧头纯净分离二进制标准输出与标准错误，避免换行符转义破坏 `yamux` 帧结构。
   - 后台分离任务读取 `StartExecResults::Attached.output`，将 `LogOutput::StdOut` 写入标准输出管道，将 `LogOutput::StdErr` 写入标准错误管道；通过 `tokio::io::join` 将标准输出管道读端与 `Attached.input` 组合为 `RightStream.io`，标准错误管道读端作为 `RightStream.stderr`。

### 3.5 扩展新后端

接入新的目标执行环境（例如 Kubernetes Pod、Podman 或虚拟机通信通道）仅需两步，上层 `mux`、`acp`、`left`、`right`、`mcp_right` 与 `mcp_bridge` 无需修改：
1. 在 `config.rs` 的 `BackendConfig` 枚举中增加新的配置变体及可选 URI 前缀解析规则。
2. 在 `src/backend/` 下新增模块实现 `Backend` trait 的三个方法并在后端工厂函数中注册。

---

## 4. 多路复用协议（`yamux`）

左手通过 `backend.spawn_right(&remote_bin_path)` 启动目标环境内的 `<remote_bin_path> right`，使全部控制信令、ACP 数据流与双向 MCP 工具调用共享同一条底层流，不依赖目标环境的端口映射或端口转发能力：

- **标准错误（`RightStream.stderr`）**：右手的 `stderr` 实时转发到左手的 `stderr` 并附加 `[right] ` 前缀；左手与右手的所有日志统一输出至 `stderr`，保证 `stdout` 通道纯净。
- **标准输入输出（`RightStream.io`）**：运行 `yamux::Connection`（左手为 `Mode::Client`，右手为 `Mode::Server`）。

每条新打开的 `yamux` 流首行固定为一条以 `\n` 结尾的 JSON 路由头，随后直接切换为对应协议的原始字节流：

| 发起方向 | 流路由头 | 用途 | 负载协议 |
| :--- | :--- | :--- | :--- |
| 左手 -> 右手 | `{"kind":"control"}` | 初始化握手与运行参数下发 | 单次请求-响应 JSON 行 |
| 左手 -> 右手 | `{"kind":"acp"}` | `remote` 模式下转发 ACP 流量 | 原始 ACP NDJSON 双向字节流 |
| 左手 -> 右手 | `{"kind":"mcp_right"}` | `local` 模式下调用右手 MCP 工具 | 原始 MCP stdio JSON-RPC |
| 右手 -> 左手 | `{"kind":"mcp_left","route":"<id>"}` | `remote` 模式下调用左手桥接的宿主 MCP | 原始 MCP stdio JSON-RPC |

### 4.1 `control` 握手消息定义

```rust
#[derive(Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum InitRequest {
    Local {
        server_name: String,
        remote_cwd: Option<String>,
        tools: Vec<String>,
        shell: Vec<String>,
    },
    Remote {
        command: String,
        args: Vec<String>,
        env: Vec<(String, String)>,
        cwd: Option<String>,
        attach_dir: Option<String>,
    },
}

#[derive(Serialize, Deserialize)]
pub struct InitResponse {
    pub remote_bin: String,
    pub remote_socket: Option<String>,
    pub resolved_cwd: String,
}
```

在 `remote` 模式下，右手完成目标 Agent 启动与目标环境 Unix Domain Socket 绑定后返回 `remote_bin` 与 `remote_socket`。左手凭借这两个字段直接在本地改写 ACP 会话建立请求中的 `mcpServers`，右手无需解析任何 ACP 协议消息，仅需将 `acp` 流与目标 Agent 子进程的标准输入输出直接桥接。

---

## 5. ACP 代理与 MCP 注入机制

### 5.1 统一 ACP 代理层

无论处于 `local` 模式还是 `remote` 模式，左手均运行同一套 ACP NDJSON 代理循环，上游为左手自身标准输入输出（连接本地 ACP 客户端），下游为抽象的 `AsyncRead + AsyncWrite` 后端流：
- `local` 模式：下游是本地 Agent 子进程的标准输入输出。
- `remote` 模式：下游是发往右手的 `acp` `yamux` 流。

代理按行读取 JSON-RPC 消息，除以下两类请求外，其余全部请求、响应与通知（含 `session/prompt`、`session/update`、`session/cancel`、`session/request_permission` 以及扩展方法）均原样透传：

1. **`initialize` 请求**：
   - 使用 `agent-client-protocol-schema` 解析参数；当 `strip_client_capabilities = true` 时，将 `clientCapabilities.fs` 置空（`readTextFile = false`、`writeTextFile = false`）且 `clientCapabilities.terminal = false`，再重新序列化转发。
2. **会话建立请求（`session/new`、`session/load`、`session/fork`、`session/resume`）**：
   - **`local` 模式**：在 `params.mcpServers` 末尾追加右手 MCP 服务器条目：
     ```json
     {
       "name": "<remote_mcp.server_name>",
       "command": "<local_hand_exe>",
       "args": ["mcp-bridge", "--socket", "<left_unix_socket>", "--route", "right"],
       "env": []
     }
     ```
   - **`remote` 模式**：
     - 若 profile 或命令行配置了目标 `cwd`，将 `params.cwd` 替换为右手返回的 `resolved_cwd`。
     - 遍历 `params.mcpServers` 中的每一项宿主 `McpServer`，生成唯一 `route_id`（递增序号加服务器名称）写入 `LeftMcpRegistry`，并将该项替换为：
       ```json
       {
         "name": "<原始 name>",
         "command": "<remote_bin>",
         "args": ["mcp-bridge", "--socket", "<remote_socket>", "--route", "left:<route_id>"],
         "env": []
       }
       ```
     - 同时向 `params.mcpServers` 追加提供 `list_tools` 的 `hand` 自身 MCP 服务器（默认名称取 `[remote_mcp].server_name` 即 `"remote"`，与宿主服务器重名时依次顺延为 `"remote-1"`、`"remote-2"`），其路由注册在同一 `LeftMcpRegistry` 中并绑定本次会话的宿主服务器列表。
   - **`systemPrompt` 追加（`local` 与 `remote` 通用）**：左手在每次会话建立请求中均向 `params.systemPrompt` 追加文本块（原请求未携带或为 `null` 时构造 `mode: "append"` 的 `SystemPrompt`；已携带时保留原有 `mode` 并在 `content` 末尾追加文本块），内容包含：
     - 若启动时传入了 `--attach`，列出附件路径说明（`local` 模式填入本地绝对路径，`remote` 模式填入通过 SFTP 上传后的远程绝对路径）。
     - 列出本次会话中由 `hand` 注入或改写桥接的全部 MCP 服务器名称，并说明可通过对应服务器上的 `list_tools` 工具查询全部可用工具名称与描述。

选用 `McpServer::Stdio` 作为注入形态的原因在于 ACP 协议规定所有 Agent 必须支持 `stdio` 传输（`http` 与 `sse` 属于可选能力），且同机 Unix Domain Socket 设置 `0600` 权限，不存在本地环回端口冲突或未授权访问风险。

### 5.2 `hand mcp-bridge` 与 Unix Domain Socket 路由

本地左手（`local` 模式）与目标环境右手（`remote` 模式）在各自环境的临时目录创建权限为 `0600` 的 Unix Domain Socket（`/tmp/hand-left-<pid>.sock` 或 `/tmp/hand-right-<pid>.sock`）。

当 Agent 启动 `hand mcp-bridge --socket <path> --route <route>` 时：
1. `mcp-bridge` 连接 `<path>` 对应的 Unix Domain Socket。
2. 发送单行路由标识 `<route>\n`。
3. 执行标准输入输出与 Unix Domain Socket 的全双工字节转发，任一端到达 EOF 时退出。

收到该连接的手进程读取首行路由标识后：
- 左手收到 `right`：在该 Unix Domain Socket 上启动本地 `rmcp` 代理（`LocalRightMcpProxy`），将 `tools/list` 与 `tools/call` 路由到当前受 `LocalRightSupervisor` 托管的 `mcp_right` `yamux` 客户端；断链自动重连期间保持 UDS 连接不关闭，重连成功后通过 `CallToolResult::error` 向 Agent 上报断链与重试详情。
- 右手收到 `left:<route_id>`：向左手反向打开 `{"kind":"mcp_left","route":"<route_id>"}` `yamux` 流，并与该 Unix Domain Socket 双向转发。

---

## 6. 左手与右手 MCP 服务器详细实现

### 6.1 右手 MCP 服务器（`mcp_right.rs`）

基于 `rmcp`（启用 `server` 特性，自带 `transport-async-rw`），每当右手接收到一条 `mcp_right` `yamux` 流，将其转换为 `tokio::io::AsyncRead + AsyncWrite` 后直接交由 `rmcp` 服务实例处理。

右手按 `InitRequest::Local.tools` 动态注册对应工具，相对路径统一基于 `resolved_cwd` 解析：

| 工具名 | 参数 | 行为 |
| :--- | :--- | :--- |
| `read` | `path`, `offset?`, `limit?` | 按行读取 UTF-8 文本并附带行号，支持偏移与行数限制 |
| `write` | `path`, `content` | 自动创建缺失的父目录并写入完整文件内容 |
| `edit` | `path`, `old_string`, `new_string`, `replace_all?` | 精确子串替换；`replace_all` 为 `false` 时要求目标串在文件中唯一匹配，匹配数为 0 或大于 1 时报错 |
| `grep` | `pattern`, `path?`, `glob?`, `case_insensitive?`, `max_results?` | 使用 `ignore` + `grep-searcher` + `grep-regex` 在目标环境内纯 Rust 搜索，自动遵循 `.gitignore` 并跳过二进制文件 |
| `glob` | `pattern`, `path?`, `max_results?` | 使用 `ignore` 匹配并列出符合通配规则的文件路径 |
| `bash` | `command`, `cwd?`, `timeout_secs?` | 使用配置的 `shell` 执行命令，在独立进程组（`process_group(0)`）中运行；捕获 `stdout`、`stderr` 与退出码，超时后向整个进程组发送终止信号 |
| `set_cwd` | `path` | 校验目标目录存在后规范化路径并更新右手共享工作目录（支持绝对路径、`~`/`~/...` 与相对当前工作目录的路径），对同连接及后续 `mcp_right` 流均生效 |
| `list_tools` | 无 | 始终启用；按 `[<server_name>]` 分组返回当前右手 MCP 服务器所有已启用工具的名称与描述 |

### 6.2 左手 MCP 桥接与 `list_tools` 服务（`left.rs` / `mcp_left.rs`）

左手在收到右手反向打开的 `mcp_left` `yamux` 流后，根据 `route` 从 `LeftMcpRegistry` 查找路由条目（未找到则立即记录错误并关闭流）：

- **宿主 MCP 桥接条目**：按传输类型执行桥接：
  1. **`McpServer::Stdio(cfg)`**：在本地启动 `cfg.command`（附加 `cfg.args` 与 `cfg.env`，启用 `kill_on_drop(true)`），将其标准输入输出与 `yamux` 流直接双向转发，保持全部 MCP 协议能力与通知原样通过。
  2. **`McpServer::Http(cfg)`（Streamable HTTP）**：使用 `rmcp` 的 `StreamableHttpClientTransport` 连接本地 `cfg.url`（附带 `cfg.headers`），将 `yamux` 流封装为 `rmcp::transport::AsyncRwTransport`，在两条 `Transport` 之间直接双向转发 `ClientJsonRpcMessage` 与 `ServerJsonRpcMessage`。
  3. **`McpServer::Sse(cfg)`（旧版 HTTP+SSE）**：使用 `reqwest` 与 `sse-stream` 建立到 `cfg.url` 的 SSE 连接（附带 `cfg.headers`），读取首个 `endpoint` 事件取得 POST 地址，随后并发将 `yamux` 流中的 JSON-RPC 行通过 HTTP POST 发送至该地址，并将 SSE `message` 事件负载按行写回 `yamux` 流。
- **`hand` 自身 MCP 服务条目（`mcp_left.rs`）**：在 `yamux` 流上直接运行基于 `rmcp` 的 `LeftHandMcpServer`，提供 `list_tools` 工具；被调用时通过 `rmcp::serve_client` 并发向当前会话的全部宿主 `mcpServers`（支持 `stdio`、Streamable HTTP 与旧版 HTTP+SSE）发起 `tools/list`，按 `[<server_name>]` 分组汇总宿主服务器与自身服务器的全部工具名称及描述返回。

---

## 7. 生命周期管理与错误处理

1. **快速失败原则**：后端连接失败（SSH 认证失败、主机密钥不匹配、Docker 容器不存在或未运行）、平台架构不一致、透传环境变量缺失、目标 Agent 启动失败或 `yamux` 连接异常时，进程立即向 `stderr` 输出清晰错误并以非零退出码终止。
2. **孤儿进程清理**：
   - 所有子进程（本地 Agent、目标 Agent、本地 stdio MCP 服务器、`bash` 工具命令）均配置 `kill_on_drop(true)`；`bash` 工具与目标 Agent 置于独立进程组中，终止时清理整个进程组。
   - 本地 ACP 客户端关闭标准输入或左手收到 `SIGINT`/`SIGTERM` 时，左手关闭本地子进程、释放 `RightStream`（触发 SSH 通道关闭或 Docker exec 标准输入关闭）并删除本地 Unix Domain Socket。
   - 底层后端流关闭后，右手在标准输入读取到 EOF 时立即终止目标 Agent 与正在执行的工具进程，删除目标环境 Unix Domain Socket 并退出。

---

## 8. 代码目录结构与依赖清单

### 8.1 模块划分

```text
Cargo.toml
src/
├── main.rs            # CLI 入口（clap）：分发 left / right / mcp-bridge
├── config.rs          # Profile TOML 解析、目标 URI 与后端配置解析、CLI 参数合并与校验
├── backend/
│   ├── mod.rs         # Backend trait、ProbeInfo、RightStream 与通用 ensure_right_hand 部署编排
│   ├── ssh.rs         # SshBackend：russh（ssh_config / ProxyJump / ProxyCommand / ssh-agent）与 russh-sftp 部署
│   └── docker.rs      # DockerBackend：bollard 容器 exec 探测、tar archive API 部署与 exec 流多路分离
├── mux.rs             # yamux 会话管理与流路由头编解码
├── acp.rs             # 统一 ACP NDJSON 代理（initialize 能力裁剪、session setup 的 mcpServers 注入与改写）
├── left.rs            # 左手主流程：面向 dyn Backend 编排 local / remote 模式、本地 Unix Domain Socket 监听与宿主 MCP 桥接
├── local_right.rs     # local 模式远端连接自动重连管理器（LocalRightSupervisor）与本地 rmcp 代理（LocalRightMcpProxy）
├── right.rs           # 右手主流程：yamux 服务端、control 握手、目标 Agent 管理与目标 Unix Domain Socket 监听
├── mcp_left.rs        # 左手 rmcp 服务器（remote 模式 list_tools 聚合）与共享工具列表格式化
├── mcp_right.rs       # 右手 rmcp 服务器：read / write / edit / grep / glob / bash / set_cwd / list_tools 工具实现
└── mcp_bridge.rs      # mcp-bridge 子命令：stdio <-> Unix Domain Socket 全双工转发
```

### 8.2 核心 Crate 依赖

- **异步运行时与多路复用**：`tokio`、`tokio-util`、`futures`、`async-trait`、`yamux`
- **SSH 后端**：`russh`、`russh-sftp`、`ssh2-config`
- **Docker 后端**：`bollard`、`tar`
- **通用部署校验**：`sha2`
- **ACP 与 MCP**：`agent-client-protocol-schema`、`rmcp`（含 `server`、`client`、`transport-streamable-http-client-reqwest`）、`reqwest`、`sse-stream`
- **远程检索工具**：`ignore`、`grep-searcher`、`grep-regex`
- **命令行、配置与日志**：`clap`、`serde`、`serde_json`、`toml`、`anyhow`、`tracing`、`tracing-subscriber`
