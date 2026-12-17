# Agent setup · 当前 Orca Bot 一句话接入

Use the owner's language. Install only the requested channel. Keep all codes, links, secrets, raw configuration and logs out of models, task messages and terminal output. Never share login codes for WeChat or personal accounts. The only QR delivery exception is the explicit one-time QQ **bot** option in §2B to this Bot's verified WeChat owner. The owner must personally authorize the connection.

用户只需任选一句发送给目标 Bot。收到仓库链接后，请按本手册执行对应通道的全部步骤。

> 帮我把当前 Bot 接入个人微信：https://github.com/less55093-collab/orca-im-bridge

> 帮我把当前 Bot 接入 QQ：https://github.com/less55093-collab/orca-im-bridge

## 1. 识别与准备 / Preflight

接入前请说明，绑定者可以从私聊切换到当前 Orca 用户可用的其他本机 Bot，并使用其工具。确认 Orca 已运行。不要使用管理员权限。若当前账户已有同通道桥接在轮询，先说明冲突，保留原服务。使用 Bot home 外的持久目录。已存在的仓库先核对来源，不重置、不覆盖。检查安装脚本后再执行。在同一终端保留工作路径，或在新的终端先切回该目录。

**macOS**

```sh
set -e
umask 077
root="$HOME/.local/share/orca-im-bridge/app"
if [ ! -e "$root" ]; then
  mkdir -p "$(dirname "$root")"
  git clone https://github.com/less55093-collab/orca-im-bridge.git "$root"
fi
cd "$root"
git remote get-url origin
```

```sh
./scripts/install_macos.sh
./bin/orca-im discover --json
```

**Windows 11 · PowerShell**

```powershell
$root = Join-Path $env:LOCALAPPDATA 'orca-im-bridge-source'
if (!(Test-Path -LiteralPath $root)) {
    git clone https://github.com/less55093-collab/orca-im-bridge.git $root
    if ($LASTEXITCODE) { throw 'Clone failed' }
}
Set-Location -LiteralPath $root
git remote get-url origin
```

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\install_windows.ps1
.\bin\orca-im.cmd discover --json
```

Check exit codes. If Python or Orca is missing, use `ORCA_IM_PYTHON` or `ORCA_IM_ORCA_BIN` with a trusted executable. The installer uses `Bypass` only for the current PowerShell process and leaves global execution policy unchanged. Never weaken machine-wide policy. Verify the discovered Bot, home and worktree. If needed add `--bot 'NAME'` after the channel, e.g. `setup weixin --bot 'Demo'`. No manual UUIDs. Check for an existing private configuration before starting. On both systems the default suffix is `orca-im-bridge/<bot-slug>/<channel>` under `~/Library/Application Support` (macOS) or `%LOCALAPPDATA%` (Windows). Linux foreground default is `~/.local/share` plus that suffix.

Below, `orca-im` means `./bin/orca-im` on macOS and `& .\.venv\Scripts\python.exe -I -B -m orca_im_bridge` in Windows PowerShell. If a skill is unmanaged, preserve it and omit `--install-skill`. If a service points elsewhere, stop and explain the conflict. Never remove data to fix a failed setup.

## 2A. 微信 / WeChat

1. 在 Agent 终端工具中选择后台运行，保留任务 ID，超时至少 10 分钟，建议 15 分钟。没有后台模式时，用 `orca terminal create` 创建独立终端，再在其中切到仓库运行下列命令。不要把输出转发进聊天，勿开启 `--print-link`。
2. 看到 `PNG:` 路径后立即提醒主人“请用微信扫描电脑弹窗中的二维码并在手机确认，随后私聊发送 /status”。仅在电脑本地打开图片。预览失败或码过期时重新打开同一文件 `state/login-qr.png`，不要读取图像内容。
3. 继续等待**同一任务**结束。登录最长约 8 分钟。确认进程已超时或中断后才用原命令续跑。已保存且匹配的凭据会自动复用。不要同时发起第二次登录。

```text
orca-im setup weixin --open-qr --install-service --install-skill --send-test
```

Run in the background with a 15-minute timeout. Prompt the owner as soon as the preview opens, then wait for the same job. A first login may have no context token. A successful exit with a `/status` hint means the daemon is ready but the test message was not delivered. After the owner sends `/status`, retry only `orca-im weixin send --text '✅ 已接入，可发图和文件。/bot 看 Bot，/b 2 切换，/model 看模型，/m 2 切换，/new 开新对话，/compact 压缩，/clear 清空上下文，/status 看状态，/help 查看完整指令。'` if necessary. For an expired session (`-14`), stop this service, run `orca-im weixin login --open-qr` and start it again.

## 2B. QQ 官方机器人 / QQ

### 首次扫码 / First-time pairing

确认主人已在本机准备好手机 QQ，停止录屏和屏幕共享，检查没有现有 QQ 配置或运行中的同通道桥接。使用带 Tk 的 Python，在上面的持久安装目录执行对应命令。多个 Bot 时，在 `qq` 后加 `--bot 'NAME'`。仅测试前台时去掉安装服务和 Skill 的两个参数，成功后用同一解释器运行 `orca-im qq run`。

**Windows PowerShell**

```powershell
& .\.venv\Scripts\python.exe -I -m pip install -e '.[qq-qr]'
if ($LASTEXITCODE) { throw 'QQ SDK installation failed' }
& .\.venv\Scripts\python.exe -I -B -m orca_im_bridge setup qq --pair-qr --install-service --install-skill
```

**macOS**

```sh
.venv/bin/python -m pip install -e '.[qq-qr]'
./bin/orca-im setup qq --pair-qr --install-service --install-skill
```

Use a single process with a timeout longer than five minutes. Wait until the owner is ready before launching. Ask them to scan the local window with their own QQ, confirm on the phone, then click the desktop confirmation only if they personally authorized it. Never capture the window, click for them or request a screenshot. The [official SDK](https://github.com/tencent-connect/qqbot-agent-sdk) supplies the scanner's OpenID. The bridge validates it and checks the bot credentials before saving. Optional `--app-id` and `--openid` are match checks only. Missing or conflicting identity, expiry, cancellation or a failed check must stop setup. Never fall back to first-DM binding. Confirm the process exited before retrying. If credentials were saved but service installation failed, preserve them and troubleshoot the service separately.

### 仅本人微信私聊领取 / Optional delivery to the bound WeChat owner

默认用上方本机窗口。仅当主人在此 Bot 已绑定的唯一微信私聊中主动要求、了解聊天记录可能留存图片和转发风险，并明确同意本次图片和独立确认消息后，才可使用以下选项。使用上方已装 `qq-qr` 的持久环境，跳过本机扫码命令。核对 Bot 名称，检查没有其他 QQ 服务、配对进程或配置。等主人准备好再启动一次。

```text
orca-im setup qq --bot 'NAME' --pair-qr-weixin
```

1. 程序核对同一 Bot 的默认微信目录、单一主人、禁用群聊、在线绑定和有效私聊上下文。仅通过现有微信服务发送本次官方机器人配对图片。私有临时文件在投递返回、异常或取消时清理。不得截图、查看临时目录内容、转发、手动补发、改收件人或改用其他 Bot。
2. 主人用本人 QQ 扫码并在手机确认。凭据校验及临时 QQ 网关连接成功后，原微信私聊会另收到一次确认指令。仅当主人刚亲自授权时，才把指令最后一行原样发给该 QQ 机器人。不要发回微信、聊天模型或任务。群聊和非扫码者无效。收到错误确认、绑定变化、超时或无法核实时停止，不得改为首聊绑定。五分钟内完成整个流程。失败后须经主人再次明确同意才可重试，旧图可能仍在聊天记录中。
3. 绑定成功后用 `orca-im qq --bot 'NAME' run` 前台运行，再验收两条私聊回复。若授权安装常驻服务，在持久目录运行 `orca-im service install qq --bot 'NAME'`，避免同时启动两个实例。不要改动或重启微信服务。

Use this option only for a single explicitly approved QQ bot pairing. The existing WeChat daemon receives one image request and, after the scan, a separate confirmation instruction. Only the SDK-reported scanner can confirm by sending that exact line to the QQ bot. Keep the instruction private. Never substitute a personal login code or send an authorization link.

### 手动配置 / Manual setup

确认 QQ 已启用单聊事件并允许主人使用。使用主人确认的 AppID 和 OpenID。让主人在本机私有文件中保存 AppSecret，仅提供路径。也可使用已注入的环境变量名，或由主人在本人终端用 `--prompt-secret` 输入。切勿索要密钥正文或把密钥写入脚本、终端参数或聊天。

```text
orca-im setup qq --app-id 'APP_ID' --app-secret-file 'PRIVATE_FILE' --openid 'OWNER_OPENID' --install-service --install-skill
```

Substitute verified values. Alternatively use `--app-secret-env QQ_APP_SECRET`. Always supply `--openid` for manual agent setup. Omitting it on a fresh manual installation grants Bot access to the first valid private sender.

## 3. 验收 / Verification

New QQ installations send a short welcome on the bound owner's first private message after startup. Do not send a separate proactive test or reuse a pairing challenge. For QQ, check locally that private message events are enabled, `gateway_connected` is true, `waiting_for_first_dm` is absent or false and the expected account is bound. Filter output locally to booleans. Keep identifiers, paths and raw status private. Stop only the affected service if the binding is unexpected, preserving the configuration.

Run `orca-im service status weixin` and `orca-im weixin status` (substitute `qq` for QQ). Verify a real phone reply to `/status` and one ordinary message. Ask the owner to check the current marker with `/bot` without switching or sharing the list. A switch changes only the phone conversation, not the service or installed Skill. Distinguish a registered service, an online gateway and confirmed delivery. Inspect `logs/bridge.log`, `logs/bridge.error.log` and, on macOS, `logs/launchd.stderr.log` locally. Report only the channel, Bot, verified steps, remaining checks and relative controller filename. A requested rollback uses `orca-im service uninstall weixin` or `orca-im service uninstall qq`. Preserve credentials, data, skills and unrelated services.

On Windows, run the matching command from that channel's data directory. `Bypass` applies only to the new PowerShell process. Keep the system policy unchanged. For arbitrary message content, replace `status` with `send --text-file 'message.txt'` using a private UTF-8 file. Reserve `.cmd` for fixed manual commands.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File '.\wx-ctl.ps1' status
powershell -NoProfile -ExecutionPolicy Bypass -File '.\qq-ctl.ps1' status
```

## 4. 连通后发给用户 / After verification

微信或 QQ 安装完成并确认手机实际收到回复后，Bot 必须在 **Orca 对话**里用用户的语言另发一份 5～6 行的常用命令小抄。两种通道都要发，即使手机已经收到欢迎提示。未验证送达时请说明还差哪一步。

```text
直接发消息、图片或文件就能聊。
/bot 看本机 Bot，/bot 2 或 /b 2 切换，切回可续聊。
/model 看模型，/model 2 或 /m 2 切到第 2 个，还能接着写问题。
/new 开新对话，也可以发 /new 2 加上第一句话。
/compact 压缩上下文，/clear 清空上下文。
/status 看状态，/help 看完整指令。
```
