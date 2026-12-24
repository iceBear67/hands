---
name: hands
description: 用 hand（bb-hands）做 ACP/MCP 远程桥接。需要在本地 ACP 客户端里接入远程机器上的 agent（remote 模式），或让本地 ACP agent 安全地读写远程服务器文件、执行远程命令（local 模式），以及配置 profile、SSH 后端、附件上传和排错时使用。
---

# hands（`hand`）使用指南

`hand` 是「左右手」ACP/MCP 代理程序：本地 `hand left` 对外提供 stdio ACP 服务，经 SSH 连接目标环境，在目标上自动部署并启动 `hand right`，用一条 yamux 连接复用到目标通道。它不会让 agent 误操作本机——所有文件与命令工具都落在目标环境。

## 核心概念

- **左手 `hand left`**：在本地运行，面向编辑器/CLI 等 ACP 客户端提供 stdio ACP。
- **右手 `hand right`**：由左手在目标环境自动部署并拉起，不需要手工启动，也不需要目标开放额外端口或 SSH 端口转发。
- **MCP 桥 `hand mcp-bridge`**：由 agent 以 stdio MCP 协议启动，经同机 Unix socket 连回 hand 隧道。
- **自动部署（provision）**：连接目标后，左手按自身（或 `remote_binary`）二进制的 SHA-256 前 16 位探测 `~/.cache/bb-hands/hand-<hash>`；不存在时通过 SFTP 原子上传并 `chmod 0755`。跨操作系统/架构时用 `[provision].remote_binary` 指定预编译目标平台二进制。

## 两种模式

### `mode = "remote"`：远程 Agent + 本地宿主 MCP

1. 左手通过控制流让右手在目标环境中以指定 `cwd` 和 env 启动 `[agent]` 命令（例如目标机已装好的编码 agent 的 ACP server）。
2. ACP 客户端发来的 `session/new` 等工作目录会被替换成目标工作目录；客户端传入的宿主 `mcpServers`（stdio / Streamable HTTP / HTTP+SSE）会被左手记录，并改写为指向目标环境里的 `hand mcp-bridge`，远程 agent 调宿主 MCP 工具时经反向 yamux 回到本地执行。
3. 远程 agent 直接读写目标文件系统、执行目标命令；本地宿主只提供显式传入的 MCP 工具。

```toml
mode = "remote"

[backend]
type = "ssh"
target = "devbox"

[agent]
command = "/opt/agent/bin/agent"
args = ["--acp"]
cwd = "/home/dev/workspace/service"
```

### `mode = "local"`：本地 Agent + 远程工具

1. 左手在本地启动 `[agent]`（必须是支持 ACP stdio 的 agent，例如 `claude-code-acp` 或任一带 `--acp`/stdio 的 ACP CLI），启动参数里去掉或禁用 agent 自身的本地文件/命令工具更稳妥。
2. 左手默认屏蔽 ACP 客户端的 `clientCapabilities.fs` 和 `clientCapabilities.terminal`。
3. 收到 `session/new` 时保留原 `mcpServers`，追加指向右手的 `remote` MCP server（可用 `[remote_mcp]` 配置 server 名、shell 和启用工具）。agent 调用 `read`、`write`、`edit`、`grep`、`glob`、`bash` 都在目标环境执行。

```toml
mode = "local"

[backend]
type = "ssh"
target = "devbox"

[agent]
command = "claude-code-acp"
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]
env_passthrough = ["ANTHROPIC_API_KEY"]

[remote_mcp]
server_name = "remote"
shell = ["/bin/bash", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash"]
```

## 安装

- 直接下载 release 内的对应平台 `hand` 二进制并放到 `PATH`。
- 或从源码构建（需要 Rust，Edition 2024）：

```bash
cargo build --release
# 可执行文件在 target/release/hand
# 或安装到 $CARGO_HOME/bin
cargo install --path .
```

## 命令行

```bash
hand left --profile <文件路径或 profile 名称> [<target>] \
  [--backend ssh] \
  [--cwd <目标工作目录>] \
  [--env KEY=VALUE]... \
  [--attach <本地文件或目录>]... \
  [--remote-binary <目标平台预编译 hand>] \
  [--remote-cache-dir <目标缓存目录>] \
  [--port <端口>] \
  [--user <用户名>] \
  [--identity <私钥路径>] \
  [--ssh-config <ssh_config 路径>]
```

- `--profile`：包含 `/`、`\` 或以 `.toml` 结尾时按文件路径读取；否则读取 `~/.config/bb-hands/profiles/<name>.toml`。
- `<target>`：可省略（用 profile 里的 `[backend].target`）；支持 `[user@]<host>[:port]`、`ssh://[user@]<host>[:port]` 或 ssh_config 里的 Host 别名；命令行参数优先覆盖 profile 同名字段。
- `--attach` 可重复，见下文。
- 日志输出到 stderr，可用 `RUST_LOG=debug`（或 `RUST_LOG=info`）查看细节；远程右手 stderr 会加 `[right]` 前缀转发。stdout 是 ACP JSON-RPC，不要混入其他输出。

## Profile 参考

```toml
mode = "remote"            # 必填："local" 或 "remote"

[provision]
remote_cache_dir = "~/.cache/bb-hands"
remote_binary = ""         # 跨平台/架构时填目标平台预编译 hand 路径

[backend]
type = "ssh"
target = "devbox"          # user@host 或 ssh_config 的 Host 别名
port = 22                  # 可选
user = "dev"               # 可选
identity_file = "~/.ssh/id_ed25519"
ssh_config = "~/.ssh/config"   # 可选，默认 ~/.ssh/config
strict_host_key = true     # 默认 true，校验 known_hosts

[agent]
command = "/opt/agent/bin/agent"    # local 模式在本地执行；remote 模式在目标执行
args = ["--acp"]
cwd = "/home/dev/workspace/service"
strip_client_capabilities = true    # 默认屏蔽 clientCapabilities.fs / terminal
env_passthrough = ["API_KEY"]       # 从本地环境透传，缺失即报错退出
[agent.env]
# 固定注入目标 agent 的环境变量
# FOO = "bar"

[remote_mcp]               # 仅 local 模式生效
server_name = "remote"
shell = ["/bin/bash", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash"]
```

## 附件：`--attach`

- 可重复传本地文件或目录。
- `mode = "local"`：直接在 ACP 会话 `systemPrompt` 里给出本地绝对路径，不传输文件。
- `mode = "remote"`：启动阶段用 SFTP 上传到目标 `/tmp/bb-hands-attach-<pid>-<nanos>/`（重名文件自动放进子目录，保留原文件名），把远程绝对路径追加进会话 `systemPrompt`；右手退出时自动删除该临时目录。

## SSH 后端与认证

- 解析 `~/.ssh/config`（或 `--ssh-config`），支持 `ProxyCommand`、`ProxyJump`、`ssh-agent`、`IdentityFile` 与私钥认证。
- 私钥查找顺序：配置的 `identity_file` → ssh_config 的 IdentityFile → ssh-agent（`IdentityAgent` / `SSH_AUTH_SOCK`）→ `~/.ssh/id_ed25519`、`id_ecdsa`、`id_rsa`。
- 默认校验 `known_hosts`（含 hashed 条目）；主机不在或公钥变更会报错，可临时 `strict_host_key = false` 或补充 known_hosts。
- 目标 `cwd` 不存在会直接报错；省略时使用远端当前目录/用户家目录展开。

## 本地模式内置的远程 MCP 工具

相对路径基于目标工作目录解析：

| 工具 | 参数 | 说明 |
| --- | --- | --- |
| `read` | `path`, `offset?`, `limit?` | 读 UTF-8 文本并带行号 |
| `write` | `path`, `content` | 自动建父目录并写完整内容 |
| `edit` | `path`, `old_string`, `new_string`, `replace_all?` | 精确子串替换；`replace_all=false` 时要求唯一匹配 |
| `grep` | `pattern`, `path?`, `glob?`, `case_insensitive?`, `max_results?` | 遵循 `.gitignore`，跳过 `.git` 与二进制 |
| `glob` | `pattern`, `path?`, `max_results?` | 列文件路径，遵循 `.gitignore` |
| `bash` | `command`, `cwd?`, `timeout_secs?` | 独立进程组执行，返回退出码/stdout/stderr，超时杀整组 |

## 在 ACP 客户端中使用

- 本地标准输入输出运行 `hand left --profile <name>`，作为客户端的 ACP agent server（例如编辑器自定义 agent 的 command=`hand`，args=`["left","--profile","devbox"]`）。
- 作为后台子代理时（如 bearbot/pi ACP 定义）：`transport: acp`、`command: hand`、`args: ["left","--profile","..."]`；如果宿主把附件通过环境变量 `BEARBOT_SUBAGENT_ATTACHED_FILES`（逗号 join）传入，可用一个小 wrapper 拆开后转成重复的 `--attach <path>` 再 `exec hand left ...`。
- ACP 权限请求由客户端处理；非交互后台使用时注意自动放行策略；需要交互式 `authenticate` 的 agent 不适合无人值守场景。

## 排错

- 先看 stderr：`RUST_LOG=debug hand left --profile ...`；远程右手日志带 `[right] `。
- SSH 连不上：先手工验证 ssh_config 的 ProxyCommand/ProxyJump 与代理链路，再检查 known_hosts（`host key not found` / `host key mismatch`）。
- 首次连接卡在 `provisioning right-hand binary`：目标需要能跑 SFTP subsystem 且目标准确得到上传的二进制；限速/断流链路可能导致上传超时，可预先把相同哈希的 `hand` 放到 `~/.cache/bb-hands/hand-<hash>` 并 chmod 755，或把目标平台二进制 gzip 后断点上传再解压。
- agent 没工具/找不到命令：确认 `[agent].command` 在目标（remote 模式）或本地（local 模式）存在，`env_passthrough` 需要本地存在，`cwd` 在目标存在。
- 宿主 MCP 没出现：确认客户端在 session/new 里正确传入 mcpServers，且 agent 支持 ACP 动态 mcpServers；`hand` 会保留并按协议桥接。
