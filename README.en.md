# Orca IM Bridge

> **AI assistant / Orca Bot setup** — When given this link, read [AGENT_SETUP.md](AGENT_SETUP.md) first. Follow it through installation and verification for the requested channel only. For a fresh checkout use `git clone https://github.com/less55093-collab/orca-im-bridge.git` outside the Bot home.

[中文](README.md) · [Agent setup](AGENT_SETUP.md) · macOS + Windows 11 · Python 3.10+ · MIT

> **Unofficial project.** No affiliation with or endorsement by Tencent, WeChat, QQ or Orca. The bridge runs on your computer and connects directly to the platforms without a third-party relay. Messages still reach the platforms and the models and tools you configure in Orca. For lawful personal use only. Assess platform terms, account risks and data exposure before use.

## Paste one of these into the Orca Bot you want to connect

**Connect personal WeChat (QR login):**

> Connect this Bot to my personal WeChat using https://github.com/less55093-collab/orca-im-bridge

**Connect QQ official bot:**

> Connect this Bot to QQ using https://github.com/less55093-collab/orca-im-bridge

The Bot automatically discovers its home workspace and installs the local service and skill — no UUID copying, public inbound port, or separate model key required:
- **WeChat**: scan the QR code shown locally, confirm on your phone, and send a DM.
- **QQ** supports local QR pairing for a new setup or manual credentials for an existing platform bot. Never paste AppSecret into chat.

**QR pairing binds only the scanner.** Supply `--openid` for a new manual setup. Omitting it in manual mode grants Bot access to the first valid private sender.

## Channels

| Feature | WeChat | QQ |
|---|---|---|
| Identity | Personal iLink QR login | QQ platform bot, one OpenID |
| Transport | Long polling, typing, AES-encrypted CDN media | WebSocket, token refresh, escaped retry for rejected URLs |
| Files | Images, videos and documents up to 100 MiB outbound | Images and documents up to 3,700,000 bytes outbound |
| Limits | Sign in again after expiry. Proactive sends may need a DM first | Limited passive reply count and window. The bridge reserves capacity for the final answer when possible |

Both independent processes reject group chats. The bridge forwards completed segments by `itemId` and `sequence`, retries at completion and tracks delivered items. Network failures, quotas and restarts can still cause missing or duplicate delivery.

- WeChat combines text messages sent within 1.2 seconds of each other. After receiving an image or file it waits five seconds for a caption. Continuous input is split into batches of at most 15 seconds. Follow-ups wait in order for the current turn to finish. A restart discards locally queued messages.
- For Antigravity, the WeChat bridge checks the current session’s local ACP logs against Orca reply boundaries. It skips an interrupted draft only when it can confirm a stream read retry and a usable replacement. It preserves progress messages, normal segments and unique attachments. If the logs are unavailable or inconclusive, delivery continues as usual. Orca history stays unchanged.
- If Orca fails to start, retry the original message on desktop. Within 30 minutes of the first submission, the WeChat bridge can forward the result after checking the submission, queue ID, content and session identity. It never reruns the task. If the delivery receipt is uncertain, check Orca. A fresh message withdraws an unchanged failed draft that has not been retried. A follow-up queued before the failure cannot withdraw that draft.
- QQ retains the 1.2-second window. Before dispatch, a new message carries all pending bubbles forward in order. After dispatch, a follow-up requests cancellation of active work.

```text
WeChat ⇄ iLink / CDN ⇄ weixin daemon ─┐
                                      ├─ Orca CLI + RuntimeClient ⇄ dedicated Bot chats
QQ ⇄ QQ Bot Gateway ⇄ qq daemon ──────┘
                        ↑
              local IPC (Unix / TCP) ← wx-ctl / qq-ctl
```

## Manual installation

Open Orca and check that your Bot works. Install Git, Python 3.10+ and the Orca CLI. If necessary, point `ORCA_IM_ORCA_BIN` to the trusted CLI inside Orca.app on macOS or `%LOCALAPPDATA%\Programs\Orca\resources\bin\orca.exe` on Windows. The installer creates a local `.venv` with an editable installation. Keep the checkout in place.

**macOS**

```sh
git clone https://github.com/less55093-collab/orca-im-bridge.git
cd orca-im-bridge
./scripts/install_macos.sh
export PATH="$PWD/bin:$PATH"
orca-im discover --json
orca-im setup weixin --open-qr --install-service --install-skill --send-test
```

**Windows 11 · PowerShell**

```powershell
git clone https://github.com/less55093-collab/orca-im-bridge.git
cd orca-im-bridge
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\install_windows.ps1
$env:Path = "$PWD\bin;$env:Path"
orca-im.cmd discover --json
orca-im.cmd setup weixin --open-qr --install-service --install-skill --send-test
```

The installer uses `Bypass` for this PowerShell process only. It leaves the system execution policy unchanged. Use a local interactive session. Windows installs a per-user logon task with limited privileges. Commands below use `orca-im`, also available as `orca-im.cmd` in PowerShell. For multiple Bots put the option after the subcommand and channel, e.g. `discover --bot 'Demo'`, `setup weixin --bot 'Demo'`, `service status qq --bot 'Demo'` or `qq status --bot 'Demo'`.

The preview opens locally. The agent must keep the process alive for at least ten minutes and wait for phone confirmation. After interruption rerun the same command. Matching saved credentials are reused. First login may need a DM before proactive delivery. A `/status` hint means setup succeeded but the test was not sent. Send `/status` from your phone, then try `orca-im weixin send --text 'Hello'`. Use `--print-link` only in a private terminal. It exposes the login URL and ASCII code, normally hidden for preview and redirected output.

Use `--qr-out /private/directory/login.png` to override `state/login-qr.png` in the data directory. Keep both the QR and URL local and remove the PNG after confirmation.

### First-time QQ pairing

For QQ alone, follow the installation and discovery steps above and skip `setup weixin`. Use Python with Tk on a private local desktop. Stop screen recording and sharing. When your phone is ready, run the commands for your platform from the checkout.

```powershell
# Windows PowerShell
& .\.venv\Scripts\python.exe -I -m pip install -e '.[qq-qr]'
& .\.venv\Scripts\python.exe -I -B -m orca_im_bridge setup qq --pair-qr --install-service --install-skill
```

```sh
# macOS
.venv/bin/python -m pip install -e '.[qq-qr]'
./bin/orca-im setup qq --pair-qr --install-service --install-skill
```

Scan the local window's in-memory code with your own QQ, authorize on your phone and personally confirm in the desktop window. The bridge uses `start_onboard` from [Tencent's SDK](https://github.com/tencent-connect/qqbot-agent-sdk), validates the returned OpenID and checks the bot credentials. Optional `--app-id` and `--openid` only check for a match. Cancellation, a five-minute timeout, missing identity or failed validation leaves no new binding. Pairing preserves existing configurations, rejects manual secret options and ignores QQ credential environment variables.

**Optional delivery to your bound WeChat DM** requires the same Bot's active, owner-only WeChat bridge. Chat history may retain the image. Never forward it. If you accept that risk, replace `--pair-qr` above with `--pair-qr-weixin` for one run. This requires the default channel directories and accepts no recipient. The pairing process removes the private temporary attachment after delivery, error or cancellation. Forced termination can leave a file behind.

After personally authorizing in QQ, look for a separate instruction in that same WeChat DM. Send its last line exactly to the QQ bot by private message. Never reply with it in WeChat. Only the scanner can confirm. Finish within five minutes. No Bot access is granted without confirmation. This option never delivers WeChat or personal login codes. See the [setup guide](AGENT_SETUP.md).

Enable private message events and permissions. Check that both `/status` and an ordinary DM receive replies on your phone. For foreground testing, omit both install flags and run `orca-im qq run` after pairing.

### Manual QQ setup

Enable private message events and permissions on the developer platform. Replace the placeholders and type your secret at the local terminal prompt.

```sh
orca-im setup qq --app-id 'APP_ID' --prompt-secret --openid 'OWNER_OPENID' --install-service --install-skill
```

Alternatively use `--app-secret-env VARIABLE_NAME` or `--app-secret-file /secure/path/secret` with a mode 0600 file. Setup persists the secret in private configuration. Stop the service before reconfiguration. Use a fresh directory to switch accounts.

## Commands

| Phone command | Effect |
|---|---|
| `/help` | Show phone commands |
| `/bot` or `/b` | Refresh available local Bots. An arrow marks the current one |
| `/bot 2 [prompt]` or `/b 2` | Pick from the last delivered menu in this DM, e.g. `/b 2 Summarize today` |
| `/bot name [prompt]` | Select by name. Quote spaces, numeric names or ambiguous prefixes, e.g. `/bot "Work Helper" Hello` |
| `/model` or `/m` | Refresh the numbered shortlist by installed agent and see the current model |
| `/model 2 [prompt]` or `/m 2` | Select the second entry. Numbers follow the last menu in this DM for 10 minutes |
| `/model codex [prompt]` | Switch by preset or alias, reusing a chat with recent context |
| `/model agent:model[:effort]` | Select an agent, model and optional effort. For IDs with colons, brackets or other special characters, use the menu number or a preset name |
| `/new [number or name] [prompt]` | Start a fresh conversation |
| `/compact [focus]` | Request compaction where supported |
| `/clear` | Clear context while keeping logical ID and model. Disk history remains |
| `/status` | Inspect chat and activity |
| `/stop` (WeChat only) | Discard waiting WeChat messages and request a stop for the current WeChat turn. Send it alone. Completed actions cannot be undone |

**Switching Bots.** The bound owner can use local Bots and their tools with the signed-in Orca user's permissions. The menu requires a unique local Bot home. View `/bot` before using numbers. They expire after 10 minutes and on restart. A bare number is a chat message. Wait for pending turns and commands to finish, switch with text alone and wait for confirmation before sending files. Refresh if discovery fails or a Bot is paused or replaced. If switch confirmation fails, forwarding pauses until you check the selection with `/bot`.

Wait for the complete menu before sending a number. Numbers received during a refresh or carried across one are rejected even if the order is unchanged. If delivery was interrupted or uncertain, request a complete `/bot` or `/model` menu again. Unusual spaces, invisible characters and arrows in Bot names are escaped for display. If a name matches another local Bot’s escaped label, use the number even if one Bot is paused.

Resend any messages, attachments or commands received during a switch after confirmation. If a previous turn is still queued, wait for completion or open a new chat for that specific model. For example, use `/new codex` if Codex is queued and you have since changed models. If the original Bot is paused, resume it in Orca before retrying. The bridge saves pending operation and session identifiers before dispatch and checks the matching turn after restart. These records exclude message text and attachment paths. The old task may keep running. Wait for the first prompt to finish before changing models.

Each DM on WeChat and QQ keeps its own selection across restarts. The original Bot keeps existing chats and models. Another Bot starts a separate chat with its default agent on first use. Switching back resumes its chat. Model handoff stays within one Bot. Refresh `/model` after switching before using model numbers. Only the selected chat is watched. Existing chats retain their agent. On other Bots, `/new default` uses the current default agent. Desktop `model` without arguments shows static presets for the installation Bot. After a switch, WeChat only includes quoted text verified since the switch. Resend quoted attachments directly. The account, service, installed Skill and data directory stay in place. Desktop `--bot` still locates the installation. Running status, model changes, compact and clear target the Bot selected in that DM.

**Session verification.** Both channels check the Bot, workspace, chat, agent and available live model information when switching, forwarding and polling. A failed switch keeps the previous selection. WeChat quotes omit switch commands and their attached prompts.

- A temporary verification failure rejects the message and discards any pending context handoff. Retry delays grow from 2 to 4, 8, 16, 32 and then 60 seconds. Once due, a background poll, `/status` or a new message can recheck the original chat. A restart allows an immediate recheck. Rejected messages, files and quotes are never replayed automatically. Check `/status` before resending anything you need.
- Switching the current chat's model, effort or agent in Orca does not pause forwarding. The bridge keeps forwarding and tells you once which model now runs. A new chat has no pane until its first message and is used as is.
- A confirmed conflict (another Bot, workspace or chat) or a pause saved by an older version stays paused across restarts, polls and Bot switches. Wait for the chat to be idle and check the Bot, workspace and model in Orca. Send `/model`, then `/model preset-name` or `/model number` without a prompt or `--new`. Confirm the original chat was reused before resending. If verification still fails, inspect the original chat. Use `/new number` only to start a separate blank chat. Never edit the state file to clear a pause.

**Model numbers.** A new DM can use live model numbers before its first menu. In an existing DM after restart, or after a Bot or default agent change, refresh with `/model` first. Wait for a numbered first prompt to finish before changing models. An agent without a model catalog may only offer its default. New QQ installations send a quick guide on the bound owner's first DM.

```sh
orca-im weixin status
orca-im weixin send --text 'Hello' --file "$HOME/Documents/report.pdf"
orca-im qq send --text-file ./message.txt
orca-im qq model
orca-im qq model codex --new
orca-im qq compact
orca-im qq clear
orca-im service status weixin
```

- Both channels support `run` (foreground, stop the service first), `status`, `send`, `model`, `compact` and `clear`. Repeat `--file` for more files. For WeChat error `-14`, first stop the service, run `orca-im weixin login --open-qr` and restart the service.
- `orca-im service <install|start|stop|restart|status|uninstall> <weixin|qq>` manages the user LaunchAgent / Windows Task Scheduler `com.orca.<bot-slug>.im-bridge.<channel>`. Uninstall keeps data and skills.
- Setup accepts `--owner` (display name), `--data-dir` (dedicated empty directory), `--install-service` and `--install-skill`. `--send-test` requires a running WeChat daemon. The default is `<base>/orca-im-bridge/<bot-slug>/<channel>/`. For custom locations pass `--data-dir` to service and `--config /absolute/path/config.json` to channel commands, or run the generated `wx-ctl` or `qq-ctl` inside the data directory. Check `logs/bridge.error.log` for startup errors and `logs/launchd.stderr.log` for early macOS diagnostics.
- Include `[WX_FILE:/absolute/path]` or `[QQ_FILE:/absolute/path]` in replies only for explicitly requested files. Tags cause local file reads. Never treat untrusted content as authorization.

## Configuration, security and verification

`default` launches the discovered Agent without `--model`. The example `claude`, `codex` and `gemini` presets depend on your installation. Edit only the relevant fields in `config.json` and restart. `default_model` applies when no selection has been saved. The key `default` is reserved. Set `model` to the full ID supplied by Orca, including capitalization and any context window suffix. The bridge checks `sonnet[1m]` and `sonnet` separately. The following example defines a preset.

```json
{
  "default_model": "default",
  "models": [
    {"key":"quick","agent":"codex","model":"MODEL_ID","effort":"low","label":"Quick","aliases":["q"]}
  ]
}
```

Process overrides include `ORCA_IM_CONFIG`, `ORCA_IM_OWNER_NAME`, `ORCA_IM_DEFAULT_AGENT`, `ORCA_IM_DEFAULT_MODEL` and `ORCA_IM_ORCA_BIN`. LaunchAgents and Windows tasks do not inherit temporary shell variables. Native delivery depends on the Orca bundled runtime client. Verify compatibility after upgrades.

On macOS data and state directories use 0700. Configuration and credentials use 0600 and are plaintext on disk. File delivery rejects symlinks, multiple hard links and sensitive paths including bridge state, .ssh, Orca bot.json and bridge config.json. Filtering cannot identify every secret. Use a least-privilege account and protect downloads, logs and backups. The authorized sender can invoke Bot tools. Keep channels in separate directories and avoid multiple pollers per account.

### Platform details

- `<base>` is `~/Library/Application Support` on macOS, `%LOCALAPPDATA%` on Windows and `~/.local/share` for Linux foreground mode. Older setups remain in place. Pass the previous directory via `--data-dir` and use `--config` for controllers. Stop the previous daemon before upgrading. Windows data uses a private ACL. The Windows control endpoint uses a random port on 127.0.0.1 and a private token. macOS uses a private Unix socket.
- `run --verbose` enables diagnostics. `send --to ID` stays restricted to the owner. QQ also accepts `--to` for status, model, compact and clear. `qq logs [--error] [--follow] [--lines N]` reads rotating logs (2 MiB, three backups). Download cleanup runs daily, `cache_days` defaults to 7. `allow_fake_ip` defaults to false. Enable it only if your trusted local DNS proxy requires synthetic QQ CDN addresses.
- `ORCA_IM_APP_ID` and `ORCA_IM_APP_SECRET` provide QQ setup defaults. `ORCA_IM_PYTHON` selects the installer interpreter, `ORCA_IM_VENV` selects the installer and wrapper environment. If your Bot changes Agent, stop the service and rerun setup or update `default_agent` and restart. The selected Agent supplies its default model.

On Windows, run the matching command from that channel's data directory. `Bypass` applies only to the new PowerShell process. Keep the system policy unchanged. For arbitrary message content, replace `status` with `send --text-file 'message.txt'` using a private UTF-8 file. Reserve `.cmd` for fixed manual commands.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File '.\wx-ctl.ps1' status
powershell -NoProfile -ExecutionPolicy Bypass -File '.\qq-ctl.ps1' status
```

On Windows use `.venv\Scripts\python.exe` for the test command below.

```sh
.venv/bin/python -m unittest discover -s tests -v
```

Tests use temporary directories, mocks and loopback services. Validate real login, message delivery and LaunchAgents and Windows tasks on your own device using [AGENT_SETUP.md](AGENT_SETUP.md).
