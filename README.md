# Orca IM Bridge

> **AI 助手 / Orca Bot 接入入口**　收到本仓库链接后，先读 [AGENT_SETUP.md](AGENT_SETUP.md)，按手册完成用户指定通道的安装与验收。如需新副本，在 Bot 主目录外执行 `git clone https://github.com/less55093-collab/orca-im-bridge.git`。

[English](README.en.md) · [智能体接入手册](AGENT_SETUP.md) · macOS + Windows 11 · Python 3.10+ · MIT

> **非官方项目**，与腾讯、微信、QQ 和 Orca 均无隶属或背书关系。桥接进程在你的电脑上直连平台，无第三方桥接中转。消息仍会交给平台及你配置的 Orca 模型和工具。仅限个人合法合规使用，请自行评估平台条款、账号和数据风险。

## 把下面这句话发给想连接的 Orca Bot

**接入个人微信（扫码即用）：**

> 帮我把当前 Bot 接入个人微信：https://github.com/less55093-collab/orca-im-bridge

**接入 QQ 官方机器人：**

> 帮我把当前 Bot 接入 QQ：https://github.com/less55093-collab/orca-im-bridge

Bot 会自动探测自己的主工作区，安装本地服务和 Skill，无需手抄 UUID、开放公网端口或另配模型密钥：
- **微信**：电脑弹二维码后手机扫码确认，再从微信发一句话即可开始对话。
- **QQ**：首次接入可用手机 QQ 扫描本机窗口并确认。已有开放平台机器人的用户也可手动配置。切勿把 AppSecret 粘贴进聊天。

**QQ 扫码只绑定扫码者。** 手动新建配置时请指定 `--openid`，否则第一个有效私聊发送者将获得 Bot 访问权。

## 两条通道有什么区别

| 能力 | 微信 | QQ |
|---|---|---|
| 身份 | iLink 扫码锁定个人账号 | QQ 开放平台机器人，单一 OpenID |
| 连接 | 长轮询、输入提示、AES 加密 CDN 媒体 | WebSocket、令牌刷新、URL 被拒后转义重试 |
| 附件 | 图片、视频和文件，发送上限 100 MiB | 图文和文档，发送上限 3,700,000 字节 |
| 限制 | 会话过期需重新扫码，主动消息可能需要先私聊 | 被动回复次数和时间有限，尽量为终答预留一次 |

两条通道独立运行，均禁群聊。桥接按 `itemId` 和 `sequence` 转发已完成的段落，结束时补发与去重。网络故障、平台限额和服务重启仍可能造成漏发或重复。

- 微信连续文字默认在 1.2 秒内合并。收到图片或文件后会留出 5 秒等补充说明。连续输入最长 15 秒分一批。上一轮执行期间，新批次依次等待，不会打断它。待发消息只保留在内存中，重启服务会丢失。
- Antigravity 回答中途断流时，微信桥会在本机核对当前会话的 ACP 日志和 Orca 分段时间。只有确认同一生成请求断流重试、后续有可用的新回答，才会跳过被替换的残稿。正常进度、分段和仅在原稿出现的附件会保留。日志不可用或证据不足时照常转发。此处理仅影响微信，不修改 Orca 的聊天记录。
- 微信提示 Orca 启动失败时，可在桌面重试原消息。桥会核对原提交、队列编号、消息内容和会话身份。自原提交起 30 分钟内，核验成功才会转发重试结果。桥不会重跑任务。回执不明时请在 Orca 查看，桥不会自动重复发送。改发新消息会撤回尚未重试且内容未变的原草稿。失败前已排队的消息不会撤稿，遇到这种情况请查看微信提示。
- QQ 保持 1.2 秒合并窗口。投递前连发的气泡按顺序并入下一轮，投递后追问会请求取消旧轮次。

```text
微信 ⇄ iLink / CDN ⇄ weixin 进程 ─┐
                                 ├─ Orca CLI + RuntimeClient ⇄ Bot 专属会话
QQ ⇄ QQ Bot Gateway ⇄ qq 进程 ───┘
                       ↑
              本地 IPC (Unix / TCP) ← wx-ctl / qq-ctl
```

## 手动安装

打开 Orca，确保目标 Bot 可用。需要 Git、Python 3.10+ 和 Orca CLI。脚本在仓库内创建 `.venv` 并以 editable 模式安装，运行期间保留目录。找不到 CLI 时可将 `ORCA_IM_ORCA_BIN` 指向可信的可执行文件。macOS 使用 Orca.app 内的 CLI，Windows 常见位置为 `%LOCALAPPDATA%\Programs\Orca\resources\bin\orca.exe`。以下命令在仓库根目录执行。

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

安装命令中的 `Bypass` 只对本次 PowerShell 进程生效，不修改系统全局执行策略。请在 Windows 用户图形桌面运行，默认使用当前用户的普通权限登录任务。下文命令也可用 `orca-im.cmd`。多 Bot 时把参数放在子命令与通道之后，例如 `discover --bot 'Demo'`、`setup weixin --bot 'Demo'`、`service status qq --bot 'Demo'` 或 `qq status --bot 'Demo'`。

弹窗后手机扫码确认。Agent 应保持命令运行至少 10 分钟，中断后重跑同一条命令，已匹配的本地凭据会复用。首次登录可能尚无上下文，此时 `--send-test` 提示先发 `/status`，安装仍成功，测试消息尚未发出。手机发完后再用 `orca-im weixin send --text '你好'`。预览或重定向默认隐藏链接和 ASCII 码，仅在私密终端才可显式加 `--print-link`。

微信也可用 `--qr-out /私有目录/login.png` 自选位置；默认写在数据目录 `state/login-qr.png`。二维码与链接只应在本地展示，确认后可删除 PNG。

### QQ 首次扫码

仅接入 QQ 时，执行上方对应平台的安装和探测步骤，跳过 `setup weixin`。使用带 Tk 的 Python 和本机图形桌面，停止录屏和屏幕共享。准备好手机后，在仓库根目录运行对应命令。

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

用本人手机 QQ 扫描本机窗口并在手机确认，再亲自点击电脑上的授权确认按钮。本机窗口模式只在内存中生成二维码。桥接使用[腾讯官方 SDK](https://github.com/tencent-connect/qqbot-agent-sdk) 的 `start_onboard`，校验返回的 OpenID 和机器人凭据。可选的 `--app-id` 和 `--openid` 只用于比对。取消、超过五分钟、身份缺失或校验失败时不会保存新绑定。已有配置会保留，扫码不接受手动密钥，也不使用环境变量中的 QQ 凭据。

**可选的本人微信私聊投递**仅适用于同一 Bot 已绑定本人微信且私聊在线的情况。聊天记录可能保留图片，请勿转发。确认接受风险后，可将上面的 `--pair-qr` 换成 `--pair-qr-weixin`，只运行一次。它使用两个通道的默认数据目录，不允许指定收件人。微信服务读取私有临时附件，投递返回、失败或取消后由配对进程清理。配对进程异常被杀时可能残留文件。

用本人 QQ 扫码授权后，原微信私聊会另收到确认指令。仅在刚亲自授权的情况下，将最后一行原样私聊发给该 QQ 机器人，切勿发回微信。程序只接受扫码者的确认，五分钟内完成。未经确认不会开放 Bot 访问。此选项不能用于微信或任何个人账号登录码。详见[接入手册](AGENT_SETUP.md)。

确认 QQ 单聊事件与权限已启用，私聊发送 `/status` 和一句普通消息，分别核对手机收到的回复。仅前台测试时省略两个安装参数，成功后运行 `orca-im qq run`。

### QQ 手动配置

在开放平台启用单聊事件和相应权限。将下面占位符换成自己的值，在本机终端输入密钥。

```sh
orca-im setup qq --app-id 'APP_ID' --prompt-secret --openid 'OWNER_OPENID' --install-service --install-skill
```

也可选 `--app-secret-env VARIABLE_NAME` 或 `--app-secret-file /安全路径/secret`，文件请设为 0600。安装会把密钥保存在私有配置中。重新配置前先停服务，换账号请用全新数据目录。

## 操作手册

| 手机指令 | 行为 |
|---|---|
| `/help` | 查看手机指令 |
| `/bot` 或 `/b` | 查看本机可用 Bot，箭头标出当前选择 |
| `/bot 2 [首句]` 或 `/b 2` | 按本次私聊最近一次成功显示的菜单切换，例如 `/b 2 整理周报` |
| `/bot 名称 [首句]` | 也可直接发 `/bot 写作助手 润色这段话`。有空格、纯数字或前缀相同的名字用引号，例如 `/bot "工作 助手" 你好` |
| `/model` 或 `/m` | 查看当前模型，按已安装的智能体刷新精选列表 |
| `/model 2 [问题]` 或 `/m 2` | 切到第 2 项。按这条私聊里上次看到的序号选择，10 分钟内有效 |
| `/model codex [问题]` | 用预设或别名切换，复用已有会话并带上近期上下文 |
| `/model agent:model[:effort]` | 按智能体、模型和可选等级直切。模型 ID 含冒号、方括号等符号时，请使用列表序号或预设名 |
| `/new [序号或名称] [首句]` | 新建空白会话 |
| `/compact [重点]` | 请求压缩，支持程度取决于 Agent |
| `/clear` | 清上下文，保留逻辑会话 ID 和模型，不删除磁盘历史 |
| `/status` | 查询当前会话和运行状态 |
| `/stop` （仅微信） | 清空微信待发消息，请求停止当前微信任务。请单独发送，已完成的操作无法撤回 |

**切换 Bot。** 已绑定的本人私聊可以使用当前 Orca 用户有权访问的本机 Bot 及其工具。菜单只列有唯一本机主工作区的可用 Bot。先发 `/bot` 再选序号，10 分钟内有效，重启后要重新查看。单发数字仍是聊天。请单独用文字切换，等在途回复和指令结束，看到确认再发附件。目录异常、目标暂停或身份变化时请刷新确认。若确认消息发送失败，桥会暂停转发，发 `/bot` 核对当前选择后恢复。

先等菜单完整送达，再发序号。刷新期间到达或跨过一次刷新的序号会被拒绝，即使新旧序号相同。菜单发送中断或回执不明时，重新发 `/bot` 或 `/model` 看完整列表。Bot 名中的特殊空白、不可见字符和箭头会转义显示，原名和另一个本机 Bot 的转义名称重合时，即使其中一个已暂停，也请按列表序号选择。

切换确认前送达的其他消息、附件和控制指令会被拒绝，请等确认后重发。若上一轮仍在 Orca 排队，请等它结束，或按提示为排队的模型另开会话。例如，Codex 仍在排队而你已换用其他模型时，发 `/new codex`。原 Bot 暂停时，请先在 Orca 恢复它，再重试切换。桥会在派发前保存未决操作和会话标识，重启后仍需核实对应轮次已经结束。标识记录不含正文或附件路径。旧任务可能继续运行。切换附带的首句处理完成后再切模型。

微信和 QQ 分别记住选择。原 Bot 沿用原来的模型和聊天。首次切到另一 Bot 时用它的默认智能体新建会话，切回可续聊。模型交接只在同一个 Bot 内传递近期对话。切换后请先发 `/model` 刷新模型序号。只监听当前 Bot 的当前会话。其他 Bot 的已有会话保留启动时的智能体，`/new default` 会读取该 Bot 当前的默认智能体。电脑端不带参数的 `model` 只列安装时的静态预设。微信切换后仅补入本次选择期间能核实的引用文字。引用附件请重新发送。切换不改变接入账号、服务、Skill 或数据目录。电脑端的 `--bot` 仍选择安装目录，运行中的 `status`、模型切换、压缩和清空针对该私聊当前选中的 Bot。

**模型会话核验。** 微信和 QQ 在切换、转发和后台轮询时检查 Bot、工作区、会话、智能体和可用的实时模型信息。切换目标核验失败时保留原选择。微信引用不会补入切换指令及其首句。

- 提示「暂时无法核实」时，本条消息未发送。桥清除待交接标记，按 2、4、8、16、32、60 秒退避，之后每次至少间隔 60 秒。到期后后台轮询、`/status` 或新消息可触发复查。重启后可立即复查。核实原会话后恢复，拒发的正文、附件和引用不会自动补发。请先发 `/status` 确认，再重发需要的内容。
- 在 Orca 里给当前会话换了模型、思考深度或智能体时，桥照常转发，并在手机上提示一次当前模型，不会暂停。新建会话在第一条消息前还没有窗口，也照常发送。
- 提示「已暂停转发」时，可能存在身份冲突（会话的 Bot、工作区或会话本身对不上），或旧版已保存暂停状态。重启、后台核验或切回 Bot 都不会解除暂停。等会话空闲，在 Orca 确认原 Bot、工作区和模型，发 `/model` 看列表，再单独发 `/model 预设名` 或 `/model 序号` 重新核验。不要附首句或加 `--new`。确认复用原会话后再重发。核验仍不通过时请检查原会话，只有确定要另开空白会话才用 `/new 序号`。不要手改会话文件消除暂停。

**模型序号。** 全新私聊首次查看列表前可以按实时目录直接选序号。重启后已有私聊、切换 Bot 或默认智能体变化后，请先发 `/model` 刷新。编号附带的首句会等选定的会话处理完再允许切换模型。没有模型目录的智能体可能只提供默认选项。新装 QQ 后，绑定者首次私聊时会收到一份简短指令提示。

```sh
orca-im weixin status
orca-im weixin send --text '你好' --file "$HOME/Documents/report.pdf"
orca-im qq send --text-file ./message.txt
orca-im qq model
orca-im qq model codex --new
orca-im qq compact
orca-im qq clear
orca-im service status weixin
```

- 两端均支持 `run`（前台运行，先停守护服务）、`status`、`send`、`model`、`compact`、`clear`。`--file` 可重复。微信报 `-14` 时先停止服务，执行 `orca-im weixin login --open-qr`，然后重启服务。
- `orca-im service <install|start|stop|restart|status|uninstall> <weixin|qq>` 管理当前用户的 LaunchAgent / Windows Task Scheduler。标签为 `com.orca.<bot-slug>.im-bridge.<channel>`。卸载只移除服务，数据与 Skill 保留。
- `setup` 支持 `--owner`（显示名）、`--data-dir`（独立空目录）、`--install-service` 和 `--install-skill`。`--send-test` 需运行中的微信服务。默认目录为 `<base>/orca-im-bridge/<bot-slug>/<channel>/`。自定义目录时 service 也传 `--data-dir`，通道命令传 `--config /绝对路径/config.json` 或调用目录中的 `wx-ctl`、`qq-ctl`。启动失败先看 `logs/bridge.error.log`，macOS 另有 `logs/launchd.stderr.log`。
- 自动回复可带 `[WX_FILE:/绝对路径]` 或 `[QQ_FILE:/绝对路径]`。只发送主人明确要求的文件。转发标签会触发本机读取，切勿把不可信输入视为授权。

## 配置、边界与验证

`default` 使用探测到的 Bot Agent，启动时省略 `--model`。`claude`、`codex`、`gemini` 是示例预设，实际可用性取决于安装。编辑 `config.json` 时保留其余字段，重启后生效。`default_model` 用于没有已存选择的新会话，`default` 为保留键。预设的 `model` 使用 Orca 给出的完整 ID，保留窗口后缀、大小写等信息。例如 `sonnet[1m]` 与 `sonnet` 需要分别核验。以下为配置片段。

```json
{
  "default_model": "default",
  "models": [
    {"key":"quick","agent":"codex","model":"MODEL_ID","effort":"low","label":"Quick","aliases":["q"]}
  ]
}
```

进程可用 `ORCA_IM_CONFIG`、`ORCA_IM_OWNER_NAME`、`ORCA_IM_DEFAULT_AGENT`、`ORCA_IM_DEFAULT_MODEL` 和 `ORCA_IM_ORCA_BIN` 覆盖设置。LaunchAgent / Windows Task Scheduler 不继承终端的临时变量。原生投递依赖 Orca 应用内置客户端，升级后若接口变化请重新验证。

macOS 数据目录和 state 为 0700，配置和凭据为 0600，均为本机明文。附件拒绝符号链接、多硬链接、桥接 state、.ssh、Orca bot.json 和桥接 config.json 等敏感路径。过滤无法覆盖所有秘密，请使用最低权限账户，保护缓存、日志和备份。授权私聊等同于允许对方调用 Bot 的工具。两个通道各自绑定，请勿共用数据目录或让多个进程轮询同一账号。

### 平台与运维

- `<base>` 在 macOS 为 `~/Library/Application Support`，Windows 为 `%LOCALAPPDATA%`，Linux 前台模式为 `~/.local/share`。旧目录不会自动迁移，升级先停旧服务，使用 `--data-dir` 指定旧目录，通道命令用 `--config`。Windows 私有 ACL 保护数据和令牌，控制端口随机且仅绑定本机 127.0.0.1。macOS 用私有 Unix socket。
- `run --verbose` 开启诊断。`send --to ID` 仍只能发给主人。QQ 的 status、model、compact、clear 也支持 `--to`。`qq logs [--error] [--follow] [--lines N]` 查看轮转日志，每份 2 MiB，保留 3 份备份。每天清理过期下载，`cache_days` 默认 7 天。`allow_fake_ip` 默认 false，仅在可信本地 DNS 代理确实需要 QQ CDN 合成地址时开启。
- `ORCA_IM_APP_ID`、`ORCA_IM_APP_SECRET` 为 QQ 接入提供默认值。`ORCA_IM_PYTHON` 选择安装解释器，`ORCA_IM_VENV` 选择安装脚本与包装器使用的环境。Bot 更换 Agent 后需停服务重跑 setup，或更新 `default_agent` 后重启。模型沿用所选 Agent 的默认值。

Windows 下请在对应通道的数据目录中执行以下命令之一。`Bypass` 仅对本次 PowerShell 进程生效，不修改系统执行策略。发送任意消息正文时，将 `status` 换成 `send --text-file 'message.txt'`，文件使用 UTF-8 编码且仅限本人读取。`.cmd` 仅供手动运行固定命令。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File '.\wx-ctl.ps1' status
powershell -NoProfile -ExecutionPolicy Bypass -File '.\qq-ctl.ps1' status
```

Windows 测试命令的解释器换成 `.venv\Scripts\python.exe`。

```sh
.venv/bin/python -m unittest discover -s tests -v
```

测试使用临时目录、模拟接口和本地回环服务。真实扫码、平台投递和登录项启动需在自己的设备上验收。详见 [AGENT_SETUP.md](AGENT_SETUP.md)。
