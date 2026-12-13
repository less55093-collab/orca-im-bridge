# Agent setup · 给当前 Orca Bot 的接入手册

Use the owner's language. Connect only the requested channel for the current Bot on a local Mac. Run the steps yourself except phone confirmation and secure secret entry. Never publish credentials, login links, QR images, raw configuration or logs.

## 1 识别与准备 / Preflight

用户已要求安装时，按下列步骤执行。仅在 macOS 当前图形登录用户下操作，Orca 必须运行。不要使用 sudo，不改其他服务。先确认用户选择了微信或 QQ。发现已有同通道连接、非本项目 Skill 或正在运行的其他桥接时，保留原状，说明冲突，避免重复轮询、覆盖或抢占。

Use a persistent directory outside Bot home. If a checkout exists, verify its origin and use the trusted local version. Do not reset, overwrite or auto-update existing files. Inspect installation scripts before running them. Stop on failure.

```sh
set -e
umask 077
root="$HOME/.local/share/orca-im-bridge"
if [ ! -e "$root" ]; then
  mkdir -p "$HOME/.local/share"
  git clone https://github.com/less55093-collab/orca-im-bridge.git "$root"
fi
cd "$root"
git remote get-url origin
```

核对来源后执行。若在多个终端操作，每次先回到上述目录。无法找到可用 Python 时，说明需 Python 3.10+。不要自行替换系统 Python。

```sh
cd "$HOME/.local/share/orca-im-bridge"
./scripts/install_macos.sh
./bin/orca-im discover --json
```

Check the returned Bot name, local home and worktree against the requesting Bot. If the CLI lost its Bot context, use `--bot 'NAME'` consistently, based on the known current Bot. If ambiguous, ask which Bot. Never ask the user to copy a workspace ID. Default data lives at `<bot_home>/im-bridge/<channel>`. Existing managed installations should be checked with the controller's `status` before doing any setup.

## 2A 个人微信 / WeChat

先告诉用户“请在 Mac 弹出的二维码上用微信扫码并在手机确认，随后私聊发送 /status”。在本机私密终端运行下面的长命令，保持它运行至确认或超时。不要把终端二维码、链接或截图贴进聊天。二维码由本地生成，预览未打开时直接在本机打开数据目录内的 `state/login-qr.png`。刷新后重新打开同一路径。

```sh
./bin/orca-im setup weixin --open-qr --install-service --install-skill --send-test
```

Keep the process alive while the user scans and confirms. Login can take eight minutes. After success verify status and test delivery. If the proactive test alone fails, ask the owner to send a DM first, then retry only the test with `./bin/orca-im weixin send --text '✅ 已成功接入 Orca Bot'`. Avoid duplicate login. For expired credentials use `./bin/orca-im weixin login --open-qr` and `./bin/orca-im service restart weixin`.

## 2B QQ 官方机器人 / QQ

确认 QQ 开放平台机器人已启用单聊事件，主人在允许使用该机器人的范围内。优先让用户提供 AppID 和自己的 OpenID。AppSecret 由用户保存在仅本人可读的本机文件，提供路径即可。也可使用已经注入当前进程的环境变量名或让用户在自己的终端用 `--prompt-secret` 输入。绝不要求用户在聊天、命令行参数或脚本里写出密钥。

```sh
./bin/orca-im setup qq --app-id "$APP_ID" --app-secret-file "$SECRET_PATH" --openid "$OWNER_OPENID" --install-service --install-skill
```

Replace the variables with verified nonempty values. Alternatively pass `--app-secret-env QQ_APP_SECRET` instead of the file option. If no OpenID is known, explain that the first DM sender controls the Bot. Only omit `--openid` after the owner confirms exclusive private access. Ask them to send `/status` immediately. Check that `waiting_for_first_dm` clears and the masked peer matches. Stop the service on an unexpected binding. Never erase an existing binding automatically.

## 3 验收与退出 / Verify and roll back

```sh
channel=weixin  # use qq for QQ
./bin/orca-im service status "$channel"
./bin/orca-im "$channel" status
```

确认 LaunchAgent 已加载、控制端可用、手机 `/status` 有回复，再让主人发一条普通消息验证完整链路。汇报通道、Bot、已验证步骤、仍待确认步骤和本机快捷命令路径。不把“进程已加载”当作“已收到消息”。不要在未授权情况下发送其他消息。

Check `logs/bridge.log` and `logs/bridge.error.log` locally if needed. Fix access modes only on this installation. If the current Bot has an unmanaged skill, preserve it and skip `--install-skill`. For a requested rollback run `./bin/orca-im service uninstall "$channel"`. Keep data, credentials and skills unless the owner explicitly requests their removal. Never unload unrelated labels.
