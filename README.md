# bb-hands (`hand`)

`hand` 是面向 ACP（Agent Client Protocol）与 MCP（Model Context Protocol）的左右手代理程序，用于将本地 ACP 客户端与远程目标环境（当前内置 SSH 后端）衔接，并确保提供给 Agent 的文件系统与命令行工具全部指向目标环境。

## 运行模式

- **左手（`hand left`）**：运行在本地主机，面向编辑器、终端或脚本提供标准输入输出（stdio）ACP 服务；负责建立目标连接、按需自动部署右手二进制、启动目标环境中的右手进程并代理 ACP 消息。
- **右手（`hand right`）**：由左手在目标环境中自动启动，通过标准输入输出与左手复用单条 `yamux` 连接，无需目标环境开放额外端口或开启 SSH 端口转发。
- **MCP 桥接器（`hand mcp-bridge`）**：由 Agent 按 `stdio` MCP 协议启动的轻量进程，连接同机 Unix Domain Socket 并将数据转发至多路复用隧道。

### `mode = "local"`（本地 Agent + 远程工具）

1. 左手按配置文件在本地启动 Agent（配合启动参数禁用 Agent 内置的本地文件读写与命令执行工具），并默认屏蔽 ACP `clientCapabilities.fs` 与 `clientCapabilities.terminal`。
2. 收到会话建立请求（`session/new`、`session/load`、`session/fork`、`session/resume`）时，左手保留原有 `mcpServers`，追加指向右手 MCP 服务器（默认名称 `remote`）的条目，并在 `systemPrompt` 中追加该服务器名称与 `list_tools` 的使用说明。
3. Agent 调用 `read`、`write`、`edit`、`grep`、`glob`、`bash`、`set_cwd`、`list_tools` 时，工具调用经由 SSH 与 `yamux` 隧道在目标环境中执行。

### `mode = "remote"`（远程 Agent + 本地宿主 MCP）

1. 左手通过控制流指示右手在目标环境中以指定工作目录与环境变量启动远程 Agent。
2. 收到会话建立请求时，左手将请求中的 `cwd` 替换为目标工作目录，记录本地客户端传入的全部宿主 `mcpServers`（支持 `stdio`、Streamable HTTP、旧版 HTTP+SSE），将其改写为指向目标环境内 `hand mcp-bridge` 的配置，同时追加由左手提供 `list_tools` 的 `hand` 自身 MCP 服务器（默认名称 `remote`，若与宿主服务器重名则自动顺延为 `remote-1` 等），并在 `systemPrompt` 中追加全部注入与桥接的 MCP 服务器名称及 `list_tools` 说明。
3. 远程 Agent 直接操作目标环境的文件系统与命令行，调用宿主 MCP 工具或 `list_tools` 时由右手经反向 `yamux` 流转发回本地左手执行。

### 自动部署（Provision）

连接目标环境后，左手计算待部署 `hand` 二进制的 SHA-256 哈希前 16 位，探测目标缓存目录（默认 `~/.cache/bb-hands/hand-<hash>`）是否已存在可执行文件。若不存在，左手直接通过 SFTP 原子上传自身二进制（或 `remote_binary` 指定的目标平台二进制）并赋予 `0755` 权限。

## 构建与安装

需要 Rust 工具链（Edition 2024）：

```bash
cargo build --release
# 可执行文件位于 target/release/hand
```

安装到 `$CARGO_HOME/bin`：

```bash
cargo install --path .
```

## 快速开始

### 场景一：本地 Agent 连接远程 SSH 主机（例如 GitHub Codespaces）

创建配置文件 `github-workspace.toml`：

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

将配置文件与 SSH 连接参数交给左手：

```bash
hand left \
  --profile ./github-workspace.toml \
  --ssh-config /tmp/codespace.ssh_config \
  --cwd /workspaces/project \
  ssh://cs-project-host
```

### 场景二：连接预装 Agent 的远程开发机

在 `~/.config/bb-hands/profiles/company-devbox.toml` 中创建配置：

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

ACP 客户端直接按名称启动配置：

```bash
hand left --profile company-devbox
```

## 命令行参考

```text
hand left --profile <路径或名称> [<target>] \
  [--backend <ssh|docker>] \
  [--cwd <目标工作目录>] \
  [--env KEY=VALUE]... \
  [--attach <文件或目录路径>]... \
  [--remote-binary <目标平台右手二进制路径>] \
  [--remote-cache-dir <目标缓存目录>] \
  [--port <端口>] \
  [--user <用户名>] \
  [--identity <私钥路径>] \
  [--ssh-config <ssh_config路径>]
```

- `--profile`：包含路径分隔符或以 `.toml` 结尾时按文件路径读取，否则读取 `~/.config/bb-hands/profiles/<name>.toml`。
- `<target>`：支持 `ssh://[user@]<host>[:port]`、`[user@]<host>[:port]` 或 `ssh_config` 中的 `Host` 别名；省略时使用配置文件中的 `[backend].target`。命令行参数优先覆盖配置文件中的同名字段。
- `--attach`：可重复指定本地文件或文件夹，启动时向 ACP 会话建立请求的 `systemPrompt` 追加附件位置说明（保留原始文件与目录名称）。`mode = "local"` 时直接使用本地绝对路径，不执行远程传输；`mode = "remote"` 时左手在启动阶段通过 SFTP 将附件上传至远程临时目录（若存在同名文件则自动分配子目录避免覆盖，同时保持原始文件名不变），并将远程绝对路径写入 `systemPrompt`，右手退出时自动删除该临时目录。
- 日志输出至 `stderr`，可通过 `RUST_LOG` 调整日志级别（默认 `warn`）；远程右手的标准错误会附加 `[right] ` 前缀转发至本地 `stderr`。

## Profile 配置参考

```toml
# 必填："local" 或 "remote"
mode = "local"

# 可选：部署配置
[provision]
remote_cache_dir = "~/.cache/bb-hands"
remote_binary = ""                          # 跨操作系统或跨架构部署时指定预编译目标平台二进制

# 可选：默认后端配置（SSH 后端自动读取 ~/.ssh/config，支持 ProxyJump、ProxyCommand、ssh-agent 与私钥认证）
[backend]
type = "ssh"
target = "devbox"
port = 22
user = "dev"
identity_file = "~/.ssh/id_ed25519"
ssh_config = "~/.ssh/config"
strict_host_key = true                      # 默认校验 known_hosts

# 必填：Agent 启动配置
[agent]
command = "claude-code-acp"
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]
cwd = "/workspaces/my-repo"
strip_client_capabilities = true            # 默认屏蔽 clientCapabilities.fs 与 terminal
env_passthrough = ["ANTHROPIC_API_KEY"]     # 从本地环境透传，缺失时立即报错退出

[agent.env]
ANTHROPIC_BASE_URL = "https://api.example.com"

# 可选：配置 hand 注入的 MCP 服务器（server_name 在 local 与 remote 模式下均生效；shell 与 tools 仅 local 模式生效）
[remote_mcp]
server_name = "remote"
shell = ["/bin/bash", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash", "set_cwd"]

# 可选：仅 local 模式生效，配置远端断链自动重连（max_attempts = 0 时关闭自动重连并立即中止）
[reconnect]
max_attempts = 3
initial_delay_ms = 500
max_delay_ms = 5000
```

`mode = "local"` 初始握手成功后，若 SSH / 右手连接意外中断，左手会保持本地 Agent 与 `hand mcp-bridge` 连接不断开，按 `[reconnect]` 配置的指数退避策略自动重连并恢复通过 `set_cwd` 更新的工作目录；重连成功后，将断链错误与重试信息以 MCP `tools/call` 失败（`isError: true`）反馈给上级 Agent，由其决定重试；若全部重试均失败，则按原有行为终止本地 Agent 并以非零状态码退出。

## 内置 MCP 工具

`local` 模式下右手内置以下工具，所有相对路径基于目标工作目录解析；`list_tools` 在 `local` 与 `remote` 两种模式下始终可用：

| 工具 | 参数 | 说明 |
| :--- | :--- | :--- |
| `read` | `path`, `offset?`, `limit?` | 按行读取 UTF-8 文本文件并附带行号 |
| `write` | `path`, `content` | 自动创建父目录并写入完整文件内容 |
| `edit` | `path`, `old_string`, `new_string`, `replace_all?` | 精确子串替换；`replace_all` 为 `false` 时要求唯一匹配 |
| `grep` | `pattern`, `path?`, `glob?`, `case_insensitive?`, `max_results?` | 正则检索文本，遵循 `.gitignore`，跳过 `.git` 目录与二进制文件 |
| `glob` | `pattern`, `path?`, `max_results?` | 按通配规则列出文件路径，遵循 `.gitignore` 并跳过 `.git` 目录 |
| `bash` | `command`, `cwd?`, `timeout_secs?` | 在独立进程组中执行命令，返回退出码、标准输出与标准错误，超时后终止整组进程 |
| `set_cwd` | `path` | 切换后续右手文件与命令工具的默认工作目录（支持绝对路径、`~`/`~/...` 及相对当前工作目录的路径；目标必须为已存在的目录） |
| `list_tools` | 无 | 按 MCP 服务器分组列出当前会话中由 `hand` 注入及桥接的全部工具名称与描述 |

## 跨平台部署

当本地操作系统或 CPU 架构与目标主机不同（例如本机为 macOS ARM64，目标主机为 Linux x86_64）时，直接复制本机可执行文件会触发架构校验报错。可预先交叉编译目标平台的 `hand` 二进制，并通过配置文件中的 `provision.remote_binary` 或命令行 `--remote-binary` 指定路径。

## 运行测试

集成测试依赖本机可用的 `sshd`、`sftp-server`、`ssh-keygen`、`ssh-agent`、`ssh-add`、`nc` 与 `python3`，通过真实 SSH 会话端到端覆盖 `local` 模式、SFTP 自动部署与缓存复用、全部右手 MCP 工具、`remote` 模式三类宿主 MCP 桥接、`ProxyCommand`、`ProxyJump` 与 `ssh-agent` 认证：

```bash
cargo test
```

## Agent Skill（bearbot）

本仓库附带一份面向 [bearbot](https://github.com/iceBear67/bearbot) 用户的 Agent Skill：[`.agents/skills/bearbot-hands/SKILL.md`](.agents/skills/bearbot-hands/SKILL.md)。它说明如何把 `hand` 配置成 bearbot 的 ACP 后台子代理（`transport: acp`）、把 `BEARBOT_SUBAGENT_ATTACHED_FILES` 转成 `--attach` 的 wrapper、`remote`/`local` profile、远程 agent 的 steer/resume 和排错；使用 bearbot 的话可以直接把该目录复制到 `.pi/skills/bearbot-hands/`。

## 架构设计

详细协议与模块设计参见 [DESIGN.md](DESIGN.md)。
