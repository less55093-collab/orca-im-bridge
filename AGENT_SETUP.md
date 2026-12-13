# Agent setup · 当前 Orca Bot 一句话接入

Use the owner's language. Install only the channel they requested, in their interactive macOS or Windows session. Never send a QR code, link, secret, raw config or log to a model or chat. The owner must confirm the WeChat login on their phone or supply QQ credentials locally.

## 1. 识别与准备 / Preflight

确认 Orca 已运行。不要使用管理员权限。若当前账户已有同通道桥接在轮询，先说明冲突，保留原服务。使用 Bot home 外的持久目录。已存在的仓库先核对来源，不重置、不覆盖。检查安装脚本后再执行。在同一终端保留工作路径，或在新的终端先切回该目录。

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

Run in the background with a 15-minute timeout. Prompt the owner as soon as the preview opens, then wait for the same job. A first login may have no context token. A successful exit with a `/status` hint means the daemon is ready but the test message was not delivered. After the owner sends `/status`, retry only `orca-im weixin send --text '✅ 已成功接入 Orca Bot'` if necessary. For an expired session (`-14`), stop this service, run `orca-im weixin login --open-qr` and start it again.

## 2B. QQ 官方机器人 / QQ

确认 QQ 已启用单聊事件并允许主人使用。优先使用主人确认的 AppID 和 OpenID。让主人在本机私有文件中保存 AppSecret，仅提供路径。也可使用已注入的环境变量名，或由主人在本人终端用 `--prompt-secret` 输入。切勿索要密钥正文或把密钥写入脚本、终端参数或聊天。

```text
orca-im setup qq --app-id 'APP_ID' --app-secret-file 'PRIVATE_FILE' --openid 'OWNER_OPENID' --install-service --install-skill
```

Substitute verified values. Alternatively use `--app-secret-env QQ_APP_SECRET`. Only omit `--openid` after confirming the owner is the sole possible sender. The first valid DM grants Bot access. Have them send `/status` immediately. Check `gateway_connected` and `app_id`, then verify `waiting_for_first_dm` clears and the masked peer matches. Stop this service on an unexpected binding without erasing the binding.

## 3. 验收 / Verification

Run `orca-im service status weixin` and `orca-im weixin status` (substitute `qq` for QQ). Verify a real phone reply to `/status` and one ordinary message. Distinguish a registered service, an online gateway and confirmed delivery. Inspect `logs/bridge.log`, `logs/bridge.error.log` and, on macOS, `logs/launchd.stderr.log` locally. Report only the channel, Bot, verified steps, remaining checks and controller path. A requested rollback uses `orca-im service uninstall weixin` or `orca-im service uninstall qq`. Preserve credentials, data, skills and unrelated services.

On Windows, run the matching command from that channel's data directory. `Bypass` applies only to the new PowerShell process. Keep the system policy unchanged. For arbitrary message content, replace `status` with `send --text-file 'message.txt'` using a private UTF-8 file. Reserve `.cmd` for fixed manual commands.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File '.\wx-ctl.ps1' status
powershell -NoProfile -ExecutionPolicy Bypass -File '.\qq-ctl.ps1' status
```
