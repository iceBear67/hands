---
name: bearbot-hands
description: 在 bearbot 中通过 hands（hand）把远程 ACP agent 接入为后台子代理，或让本地 ACP agent 借用远程服务器的文件/命令工具。涉及 bearbot ACP 子代理定义（transport: acp）、把 bearbot 传入的 BEARBOT_SUBAGENT_ATTACHED_FILES 转成 hand --attach 的 wrapper、hand profile/SSH/附件/宿主工具共享和排错时使用。
---

# 在 bearbot 里用 hands（`hand`）接远程 agent

`hand` 是 bb-hands 的本地可执行文件：`hand left` 对外是 stdio ACP server，经 SSH 连到目标机、自动部署并启动 `hand right`，能：

- `mode = "remote"`：把目标机上已有的 ACP agent（例如 Grok Build 的 `grok agent stdio`）接成 bearbot 的 ACP 后台子代理；目标 agent 直接操作目标机文件/命令，同时在 ACP `session/new` 里由 bearbot 声明的宿主工具会经反向 yamux 桥到目标机使用。
- `mode = "local"`：在本地启动一个 ACP agent（如 `claude-code-acp`），把目标机的 `read / write / edit / grep / glob / bash / set_cwd` 通过 MCP 挂给它，适合「本地模型 agent + 临时操作远程服务器」。

本文件放到 bearbot 的 `.pi/skills/bearbot-hands/SKILL.md`；同名子代理定义放在 `.pi/agents/`。

## 1. 前提

- `hand` 在 `PATH` 或记绝对路径（release 的 musl 静态二进制可直接放到 `/bearbot/profile/bin/hand`）。
- SSH 已可用：目标机的 key 已配好并写入 known_hosts；需要代理时在 `~/.ssh/config` 配好 `ProxyCommand` / `ProxyJump`（`hand` 的 SSH 后端自己解析 `~/.ssh/config`，不依赖系统 `ssh` 命令）。
- 目标机上 agent 的命令行路径确认存在（如 `/root/.grok/bin/grok`，用 `grok agent stdio` 启动 ACP）。

## 2. remote profile（公司/远程项目开发）

放到 bearbot 工作区如 `.pi/hands/remote-dev.toml`：

```toml
mode = "remote"

[backend]
type = "ssh"
target = "devbox"            # 或 user@host、ssh_config 的 Host 别名
# port = 22
# user = "root"
identity_file = "~/.ssh/id_ed25519"
strict_host_key = true       # 需 known_hosts 有对应主机公钥，调试时可短暂 false

[agent]
command = "/root/.grok/bin/grok"
args = ["agent", "stdio"]
cwd = "/root"                # 目标机上的工作目录，必须存在
```

- `[agent].command` 是**目标机上的路径**，由远端 `hand right` 拉起；`args` 按 argv 传，不过 shell。
- bearbot 的 `session/new` 里 `cwd` 会被 `hand` 换成目标机 `cwd`；宿主 MCP 工具（bearbot 侧）会被改写成目标机上的 `hand mcp-bridge` 再反向代理回本地。同时 `hand` 会注入提供 `list_tools` 的 `remote` MCP 服务器（若宿主服务器已占用 `remote` 名称则顺延为 `remote-1`），并在 `systemPrompt` 中追加所有桥接和注入的 MCP 服务器名称及 `list_tools` 说明，供对端 agent 查询全部工具名称与描述。
- 如果目标链路抖动导致 hand 探测/自动部署失败：`hand` 首次会按自身二进制 SHA-256 前 16 位探测 `~/.cache/bb-hands/hand-<hash>`，不存在时用 SFTP 上传 21MB 左右二进制。链路慢/易断时可在目标机预先放置同哈希可执行文件（本地 gzip 后断点上传、远端解压 chmod 755）即可跳过部署。
- 需要 SSH 认证失败/代理排查时：先确认到目标 22 的 TCP/代理 CONNECT 能读到 `SSH-2.0-...` banner；`mode = "remote"` 链路断了不会自动重连，需要外部重派或恢复。

## 3. wrapper：把 bearbot 的 attachedFiles 转成 `--attach`

bearbot 的 ACP 子代理后端在派发时通过环境变量 `BEARBOT_SUBAGENT_ATTACHED_FILES` 把主代理传的 `attachedFiles` 按逗号 join 传给子代理进程（不写进任务提示词）。hand 用重复的 `--attach <path>` 接收本地文件/目录，因此需要一个小 wrapper：

```bash
#!/usr/bin/env bash
# /bearbot/profile/bin/hands-acp-wrapper
set -euo pipefail

profile="${HANDS_PROFILE:-/bearbot/workspace/.pi/hands/remote-dev.toml}"
workspace="/bearbot/workspace"
args=(left --profile "$profile")

if [[ -n "${BEARBOT_SUBAGENT_ATTACHED_FILES:-}" ]]; then
  IFS=',' read -r -a files <<< "$BEARBOT_SUBAGENT_ATTACHED_FILES"
  for f in "${files[@]}"; do
    [[ -z "$f" ]] && continue
    case "$f" in
      /*) p="$f" ;;
      *)  p="$workspace/$f" ;;   # bearbot attachedFiles 通常是工作区相对路径
    esac
    args+=(--attach "$p")
  done
fi

exec hand "${args[@]}" "$@"
```

- `remote` 模式下 hand 会在启动时通过 SFTP 把附件上传到目标机 `/tmp/bb-hands-attach-<pid>-<nanos>/`，并把远程路径追加进 ACP 会话的 `systemPrompt`；退出时自动清理。
- 附件路径要存在且非 NUL/换行；空格没问题（按参数数组传递），文件名里的逗号会被 `BEARBOT_SUBAGENT_ATTACHED_FILES` 的逗号分隔协议拆坏，避免把带逗号的路径传给 `attachedFiles`。
- wrapper 的 stdout 必须只留给 ACP JSON-RPC；不要在 wrapper 里 echo 调试信息，日志一律 stderr。

## 4. ACP 子代理定义

`.pi/agents/hands-remote.md` 示例（**不要写 model / thinking**，ACP 后端声明会被忽略/报错）：

```markdown
---
name: hands-remote
description: 通过 hands 连到远程环境里的 Grok Build ACP 代理，在远程服务器上开发与提交代码
transport: acp
command: /bearbot/profile/bin/hands-acp-wrapper
cwd: /bearbot/workspace
tools: deepseek_search, deepseek_fetch
timeoutMs: 18000000
---

你在远程服务器的项目环境中完成开发任务：直接使用远端文件系统与命令行阅读、修改、构建和测试。按任务书给的仓库路径、需求与验收标准工作；需要确认的阻塞项用 contact_supervisor 汇报。结束时汇报改动文件、测试命令与结果、未解决问题。
```

要点：

- `transport: acp` 时 bearbot 会按 `command`/`args`/`cwd`/`env` 直接 spawn，**不继承**主进程其他环境变量；`attachedFiles` 通过上面的 `BEARBOT_SUBAGENT_ATTACHED_FILES` 注入。
- `tools:` 声明的是 **bearbot 宿主侧工具**（如 `deepseek_search, deepseek_fetch` 或 `mcp:<server>` / `mcp:<server>/<tool>`），bearbot 通过 ACP 原生 `mcpServers` 暴露给远程 agent；`contact_supervisor` 始终自动追加。`read/write/bash` 等宿主内建工具不会给 ACP 子代理（远程 agent 自带远端文件/shell 能力）。
- 可按次 `extraTools` 追加宿主工具；恢复/停止/派发工具（`subagent*`、`workflow*`）永远不可用。
- 超时：定义 `timeoutMs` 或派发参数，默认 5 小时（`18000000`）。
- 派发：`subagent(agent: "hands-remote", task: "...", attachedFiles: ["inbox/xx.png"])`。失败/超时后用 `subagent_resume(runId)` 基于原 ACP 会话继续；运行中可用 `subagent_steer(runId, message)` 实时改方向（ACP 后端会先 cancel 当前轮再带新指示继续）。
- 远程 agent 如果是 Grok Build，它自带 workflow 能力：主会话不需要用 `workflow_run` 本地编排多阶段，只要在任务书里把流程（如 write → review → verify → fix）写清楚，让它自己编排、审查、验证和修复；需要调 `gh`/`git push` 时让对端 agent 在自己的远程环境里执行，bearbot 本机不代调。

## 5. `mode = "local"`：临时操作服务器

需要让本地 ACP agent（本机已安装的 `claude-code-acp` 等）借用远程服务器的读写/命令能力时，用 local profile：

```toml
mode = "local"

[backend]
type = "ssh"
target = "devbox"
user = "root"
identity_file = "~/.ssh/id_ed25519"

[agent]
command = "claude-code-acp"
args = ["--disallowedTools", "Read,Write,Edit,Bash,Glob,Grep"]

[remote_mcp]
server_name = "remote"
shell = ["/bin/bash", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash", "set_cwd"]

[reconnect]
max_attempts = 3
initial_delay_ms = 500
max_delay_ms = 5000
```

也可以不建 bearbot 子代理，直接起 `hand left --profile <local-profile>` 接任意 ACP 客户端。注意 `mode=local` 要求本地有可执行的 ACP agent；local 模式的 `[agent].command` 是本地路径。右手内置 MCP 始终额外提供 `list_tools` 工具，并在 `systemPrompt` 中追加右手 MCP 名称与 `list_tools` 说明。`mode = "local"` 运行期间若 SSH 断链，左手会按 `[reconnect]` 自动重连并在重连成功后以 `tools/call` 失败反馈断链与重试信息（同时恢复 `set_cwd` 目录）；全部重试失败时按旧行为非零退出。

## 6. 排错速查

- `hand` 日志都在 stderr，`RUST_LOG=debug hand left --profile ...` 可看握手/SSH/provision 细节；远程右手日志带 `[right] ` 前缀。
- 连接卡住无输出：多半卡在 SSH banner 或 SFTP 部署；先脱离 hand 用 TCP/代理探测目标 22 的 SSH banner。bearbot ACP 握手超时 60 秒，会把没有回 `initialize` 的子进程判失败。
- `failed to provision right-hand binary`：目标 SFTP 上传超时/SFTP 不可用；预置同哈希二进制到 `~/.cache/bb-hands/hand-<sha256前16位>` 并 755。跨平台时用 `[provision].remote_binary` 或 `--remote-binary` 指定目标平台二进制。
- agent 报 404/model not found 等：是远程 agent 自己的模型配置问题，不是 hand；先在目标机上用同样的 command/args 跑 `--help` / `models` 验证。
- 目标 `cwd` 不存在会在握手前报错；host key 校验失败就补 `known_hosts` 或临时 `strict_host_key = false`。
- hand 的 ssh_config 默认读 `~/.ssh/config`，支持 `ProxyCommand`/`ProxyJump`/`ssh-agent`/`IdentityFile`；不支持密码交互登录，要用密钥或 agent。
