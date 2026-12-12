# Server：边界、配置与接口

[文档导航](README.md) · [项目入口](../README.md)

《幻想郷闘乱記》的联网服务。它管理游客会话、房间、实时连接与断线补齐，并把玩家动作交给 `touranki-core`。规则只由 Core 裁决。

## 数据流

```text
Touranki Web ──REST/WebSocket──> touranki-server ──Go API──> touranki-core
```

Server 负责：

- 游客会话与 Bearer token；
- 创建、加入、准备、开始和结束房间；
- WebSocket 鉴权、心跳、单连接替换与增量补齐；
- 同一对局串行调用 Core；
- 按接收者拆分公开状态、私有视图、询问和事件；
- 房间到期回收、Bot 行动、真人超时托管与掉线宽限。

Server 不负责：

- 判断攻击目标、卡牌效果、胜负或任何游戏规则；
- 读取或修改 Core 的内部状态；
- 生成 UI 文案或素材。

## 启动

以下命令均在 `touranki-server/` 仓库根目录执行。

要求 Go `1.27.1`，并保持相邻目录中存在 `../touranki-core`。

```bash
go run ./cmd/touranki-server
```

默认监听 `:8080`。存活探针：

```bash
curl http://127.0.0.1:8080/healthz
```

环境变量：

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `TOURANKI_ADDR` | `:8080` | 监听地址 |
| `TOURANKI_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `TOURANKI_LOG_FORMAT` | `json` | `json` / `console` |
| `TOURANKI_ALLOWED_ORIGINS` | 空 | REST 与 WebSocket 共用的跨源白名单，逗号分隔 |
| `TOURANKI_TURN_TIMEOUT` | `60s` | 真人每次行动的时限；`0` 关闭真人计时，不关闭 Bot 或房间到期回收 |
| `TOURANKI_TIMEOUT_STRIKES` | `3` | 连续超时多少个自己的回合后认输 |
| `TOURANKI_DISCONNECT_GRACE` | `120s` | 启用真人计时时，行动者的断线宽限 |

### 浏览器来源与反向代理

REST 和 WebSocket 握手按同一规则检查 `Origin`。同源以服务端实际收到的 TLS 状态、`Host` 和端口为准（HTTP 默认 80、HTTPS 默认 443），不采信转发头。不同源时必须匹配白名单中的完整来源，如 `https://touranki.1037.games`，不支持通配符。**若代理终止 TLS、以 HTTP 连接后端，即使浏览器访问同一站点，也要显式配置外部 HTTPS 来源。**

缺少 `Origin` 的非浏览器请求仍可访问，但不能绕过身份验证。非法、重复或未获准的来源返回 `403 FORBIDDEN`，WebSocket 不升级。已知路径的合法浏览器 `OPTIONS` 预检无需 token，返回 `204`，允许 `GET, POST, PUT, OPTIONS` 及 `Authorization, Content-Type`。响应带 `Vary: Origin`；创建会话和受保护的 REST 响应带 `Cache-Control: no-store`。

## 生产部署

游戏入口：[https://touranki.1037.games/](https://touranki.1037.games/)；计协主页：[https://hustca.cn/](https://hustca.cn/)。

运行服务统一由服务器 `/root/cateam/compose.yaml` 管理：

- `gateway`：Caddy，主机仅发布 TCP 80／443 与 UDP 443；HTTP 自动跳转到 HTTPS，临时 404 映射已撤销。`/api/*` 与 `/healthz` 原路径代理到后端，支持 WSS。
- `touranki-server`：非 root、只读根文件系统，监听 Compose 内网 `:8080`，不向宿主机公开端口；`TOURANKI_ALLOWED_ORIGINS=https://touranki.1037.games`。
- 主页源文件保留在 `/root/mainpage/cateam`，线上文件由 GitHub Actions 发布至 `/srv/hustca/current`；游戏静态文件在 `/root/touranki/web/`。
- TLS 证书保存在 `cateam_caddy_data` 卷；不要使用 `docker compose down -v` 删除证书存储。
- 后端仍只有进程内存储。重新部署后端、重启或更换容器会丢失游客会话和对局；不要在进行中的牌局内发布。

本机 `~/Projects/cateam` 保存发布工具，非敏感编排配置及脚本同时版本化在主站仓库的 `deploy/`。运行路径仍为 `/root/cateam`，不因主站回退变更端口、Caddy 或后端配置。

远端源码沿用原有三个 GitHub 仓库及分支，Server 与 Core 必须保持相邻目录以满足 `replace touranki-core => ../touranki-core`：

| 远端源码工作树 | GitHub 仓库 | 分支 |
| --- | --- | --- |
| `/root/mainpage/cateam` | `HustCAteam/cateam` | `main` |
| `/root/touranki/touranki-web` | `HustCAteam/touranki-web` | `main` |
| `/root/touranki/touranki-server` | `HustCAteam/touranki-server` | `go_dev_server` |
| `/root/touranki/touranki-core` | `HustCAteam/touranki-core` | `go_dev_core` |

`/root/touranki/web/` 仅为运行静态产物，不是源码仓库。远端修改后先在相应源码仓库提交并推送 GitHub，再准备发布。

主站使用 `gentoozh-theme v0.3.23` 模块叠加 Hextra 的原生样式，现已替换为计协品牌、资料与栏目，不再展示 Gentoo 示例社区内容。首页保留 Bento 结构；站点级 `layouts/` 适配计协数据、元信息、导航、页脚、共建方向和错误页，`assets/css/site.css` 承载 Logo 蓝绿主色生成的 Material 3 明暗配色、响应式搜索入口、素材尺寸与标题换行，不修改主题模块。活动示例、成员档案等未确定内容明确标为占位，素材来源记录在主站 `data/materials.yaml`。主站只提交源码与资源，不提交 `public/`；合并到 `main` 后由 GitHub Actions 构建并原子切换发布目录，不运行整套游戏部署脚本。主站 HTTP 404 错误页由 Caddy 的主站专用错误处理提供，与已关闭的临时 404 端口无关。

`scripts/build-touranki.sh` 只归档远端三个源码仓库各自已提交的 HEAD，在本机临时工作区使用冻结 pnpm 锁文件与 Go 1.27.1 构建 Web／Server／相邻 Core；可用 `SSH_HOST`、`MAINPAGE_REMOTE_SOURCE` 和 `TOURANKI_REMOTE_SOURCE` 指定远端位置。输出仅含生产静态文件与 Linux/amd64 后端，不含原始素材，不改动源码工作树。

完整发布在本机执行：

```bash
cd ~/Projects/cateam
./scripts/deploy.sh
```

服务器不能直接访问 Docker Hub。发布脚本在本机构建镜像，通过密钥 SSH 执行 `docker image load`，再运行 Compose；宿主机原默认 Nginx 已停用。SSH 使用本机 `cateam` 别名和专用私钥，服务器只接受公钥认证，密码／交互式认证均关闭。

运维命令：

```bash
ssh cateam 'docker compose --project-directory /root/cateam ps'
ssh cateam 'docker compose --project-directory /root/cateam logs --since 10m'
```

`hustca.cn` 已完成 ICP 备案，主页页脚展示 `津ICP备2026016183号`。官网、Touranki 与密码游戏均使用标准 HTTPS，HTTP 入口自动跳转至对应域名的 HTTPS 地址。

### 标准端口与独立发布

- 计协主页：[https://hustca.cn/](https://hustca.cn/)。
- Touranki：[https://touranki.1037.games/](https://touranki.1037.games/)。
- 招新小游戏：[https://pg.hustca.cn/](https://pg.hustca.cn/)。
- Caddy 仅保留 `80:80`、`443:443` 与 `443:443/udp`；不再监听临时 404 端口，也不保留该端口的跳转服务。
- 密码游戏仅允许 `https://pg.hustca.cn` 分享来源；修改该环境变量或前端链接后，需要重新构建、发布密码游戏，保留 SQLite 数据卷。

仅更新网关配置时，在本机同步配置并只重建网关：

```bash
rsync -a compose.yaml cateam:/root/cateam/compose.yaml
ssh cateam 'docker compose --project-directory /root/cateam config --quiet && docker compose --project-directory /root/cateam up -d --no-build --pull never --no-deps gateway'
```

不要为端口调整运行整套 `scripts/deploy.sh` 或删除数据卷。网关重建会短暂断开连接，但不重建 Touranki 后端，不清空服务端的会话与对局。管理面板仍独立使用 9443。

Touranki 的游客身份和房间记录保存在当前标签页的 `sessionStorage`；不同端口属于不同浏览器来源。原临时入口的身份不会自动迁移到标准 HTTPS，玩家需从标准地址重新进入。

### 管理面板

使用 [Portainer CE 2.45.2 LTS](https://docs.portainer.io/start/install-ce/server/docker/linux)，面板本身是独立 Compose 项目，定义在本机 `cateam/panel/compose.yaml`、服务器 `/root/cateam/panel/compose.yaml`。不额外安装 1Panel、OpenResty 或数据库，不修改 Docker daemon、SSH 认证与原站点配置。

按服务器主人的选择，面板发布 `0.0.0.0:9443`（公网 IPv4），主机侧不设来源 IP 白名单；只提供 HTTPS，HTTP 接口关闭，8000／9000 不发布。直接访问 `https://121.40.128.93:9443`，不再要求 SSH 隧道。现有安全组已允许本次公网测试来源，本次未修改云端规则；若其他网络无法连接，应核对实例安全组 TCP 9443 的来源范围，全网 IPv4 应为 `0.0.0.0/0`。

```text
证书 SHA-256：66:AA:2F:08:E6:0E:BE:97:09:40:7F:2D:BA:94:80:39:99:A9:DC:0A:F0:86:76:F2:AA:BC:17:12:B4:B2:10:47
```

Portainer 保留自签名证书，浏览器会显示证书警告；首次登录前必须核对上述指纹，不要在公网盲目忽略警告。该指纹先经可信 SSH 获取，再与公网实际证书核对一致。初始化用户名为 `admin`，初始化随机密码保存在本机 `~/.ssh/cateam_portainer_password`，权限 `600`，不写入版本控制或命令日志。若已在面板修改账号或密码，以当前设置为准；文件只记录初始化密码，重新运行安装脚本不会重置已有账号。

面板通过 Docker socket 连接本机环境 `primary`，具有 Docker 管理权限，等同高权限服务器操作。不要分享管理员凭据；面板中重启 Touranki 容器同样会丢失对局。

本机安装／更新配置：

```bash
./scripts/configure-panel.sh
```

脚本按固定镜像 digest 在本机取得镜像后经 SSH 传入服务器，仅更新 `cateam-panel` 项目。管理员数据库与面板状态在 `cateam-panel_portainer_data` 卷；不要用 `down -v` 删除它。已有 `cateam` 服务由 CLI 创建，在面板中属于外部部署；[Portainer 对外部资源的说明](https://docs.portainer.io/advanced/access-control)明确其编排控制有限。容器、状态、日志、镜像、网络和卷可在面板管理，Compose 内容仍以本机工程 YAML 和发布脚本为准，不复制接管既有服务。

已通过公网真实浏览器登录并识别 `primary` 环境、Docker 29.1.3 和三个运行容器；公网版本接口返回 200，未经认证访问 Docker 管理 API 返回 401，实际证书与 SSH 获取的指纹一致。只重建了面板容器，原 Caddy／Touranki 容器 ID 与启动时间保持不变；两个站点 HTTPS 和游戏探针均返回 200。

## REST API

业务响应使用统一信封：

```json
{ "ok": true, "data": {} }
```

```json
{ "ok": false, "error": { "code": "ROOM_NOT_FOUND", "message": "..." } }
```

未知路径返回 `404`，已知路径不支持的方法返回 `405` 并带 `Allow`；两者都使用上面的 JSON 错误信封。`/healthz` 成功时直接返回 `{"status":"ok"}`。

除存活探针、创建会话、版本查询和浏览器预检外，REST 请求携带（WebSocket 使用下述首条 `auth` 消息）：

```http
Authorization: Bearer <token>
```

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/healthz` | 存活探针 |
| `GET` | `/api/v1/version` | 协议版本 |
| `POST` | `/api/v1/sessions` | 以 `{"name":"玩家名"}` 创建游客会话，名称 1～24 个字符 |
| `GET` | `/api/v1/rooms` | 列出等待中的公开房间 |
| `POST` | `/api/v1/rooms` | 创建房间并以房主身份加入 |
| `GET` | `/api/v1/rooms/{id}` | 查房间快照，不含个人对局视图 |
| `POST` | `/api/v1/rooms/{id}/join` | 加入房间 |
| `POST` | `/api/v1/rooms/{id}/ready` | 以 `{"ready":true}` 或 `{"ready":false}` 设置本人的准备状态 |
| `PUT` | `/api/v1/rooms/{id}/bots` | 仅房主可在开局前设置 Bot 总数，如 `{"count":2}`；不是增加两名 |
| `POST` | `/api/v1/rooms/{id}/leave` | 原子解除成员关系；离席后同一会话可创建／加入别的房间 |
| `POST` | `/api/v1/rooms/{id}/start` | 房主开始对局 |
| `GET` | `/api/v1/rooms/{id}/state?since_seq=N` | 仅当前成员可查，返回房间快照和本人视图；游标可省略 |
| `WS` | `/api/v1/ws` | 实时状态、动作与房间公屏 |

### 建房与种子

`POST /api/v1/rooms` 最小请求为 `{"name":"房间名"}`。房间名为 1～32 个字符，`max_players` 默认 8（可选 3～8），`is_public` 默认 `true`。`ruleset` 省略或为 `null` 时使用默认规则；传对象时按 Core 建局规则检查模式和已知字段类型，保留未知扩展。非法规则返回 `400 BAD_MESSAGE`。

- **一般对局**：省略 `seed` 或传 `null`，房间快照中 `seeded:false`。Core 使用私密随机源，`game_created` 不再下发 `data.seed`，也不能从状态或补发事件取得随机流。
- **可复现对局**：`seed` 传有符号 64 位 JSON 整数，包括 `0` 和负数。快照只标记 `seeded:true`，不回显数值。手填种子可复现，牌序和骰子可预测。需要复盘时请自行记录种子、Core 版本、规则、座位和完整操作序列。

### 房间阶段与到期

同一会话同时只能加入一个房间。开局要求 3～8 名玩家且全员准备，Bot 自动准备并视为在线。房间快照的 `expires_at` 是当前阶段的绝对截止时间（RFC 3339），与单次行动的 `turn_deadline` 无关；游客会话的 `expires_at` 仍为 `null`。

| `phase` | 截止时间 | 含义 |
| --- | --- | --- |
| `waiting` | `created_at` + 24 小时 | 必须在截止前成功开局；仅发出开局请求不能延长等待期 |
| `running` | `started_at` + 24 小时 | 即使对局仍活跃，到点也回收 |
| `finished` | `finished_at` + 24 小时 | 规则胜负或超时、掉线认输后保留只读结算 |

到达截止时间即失效，无需等待下一次定时清理。加入、动作、心跳、掉线和重连均不续期。过期不会产生第四种阶段，也不会判胜、认输或公开身份。房间从列表消失，按 ID 查询返回 `404 ROOM_NOT_FOUND`，无房时提交 WebSocket `action` 或 `sync` 返回 `NOT_IN_ROOM`。旧连接的处理见下文。

主动离席立即解除成员关系，同一会话可另建或加入房间，连接和凭证仍可用。开局后若还有真人，原对局保留离席者的历史席位，但离席者不再接收该房间的消息。**最后一名真人主动离开任何阶段的房间，立即回收房间和对局**，即使还有 Bot 或结算未满 24 小时。仅断线不算离席。

## WebSocket

连接后 5 秒内用 JSON 文本发送第一条消息：

```json
{ "type": "auth", "token": "tk_..." }
```

鉴权成功后第一帧为 `welcome`。同一玩家只保留一个实时连接，新连接替换旧连接；若仍在房间内，自动订阅并取得当前状态。默认 90 秒没有客户端消息会断开，客户端可定期发送应用层 `ping`。

客户端消息：

| `type` | 字段 | 作用 |
| --- | --- | --- |
| `auth` | `token` | 鉴权并自动订阅所在房间 |
| `action` | `request_id`, `action` | 提交本人的玩家动作 |
| `sync` | `since_seq?` | 获取全量状态；有游标时补齐较新的可见事件 |
| `chat` | `room_id`, `request_id`, `text` | 向当前房间公屏发言 |
| `chat_sync` | `room_id` | 仅为本连接补齐最近 80 条公屏消息 |
| `ping` | `ts?` | 心跳 |

服务端消息：

| `type` | 内容 |
| --- | --- |
| `welcome` | 玩家身份与协议版本 |
| `room` | 房间整体快照 |
| `state` | 当前玩家可见的状态、私有数据、询问和合法动作；实时动作附带同序号的 `events`，与状态原子发送 |
| `events` | `sync` 回补的可见历史增量，仅用于日志，不是实时演出帧 |
| `chat` | `room_id` 和按 `id` 升序的 `messages`，实时推送每次一条 |
| `response` | 动作或公屏发言回执，含 `request_id`、`ok`，失败时带 `error` |
| `error` | 请求路由或同步错误，有 `request_id` 时原样带回 |
| `pong` | 心跳回应，原样回显 `ts` |

### 提交与回执

只有 `running` 房间中的当前真人成员能从自己的有效连接提交动作。`action.type` 只接受 `move`、`area`、`attack`、`play_card`、`ability`、`reveal`、`respond`、`pass`。房间、对局和身份由服务端确定；玩家动作不得调用 `create`、`start`、`state`、`abort`，也不得指定 `viewer` 或 `since_seq`。

前端从最新的 `legal_actions` 选择并原样回发，保留 `attack_all`、嵌套 `params`、`prompt_id` 以及 `false`、`0` 等有效值。其他席位、开局前和终局的合法集为 `[]`。有询问时只有被询问者能按当前窗口回答、放弃或在允许时亮牌。

动作回执只发给原连接，不转发给替换它的新连接。接受时先 `response` 后相应 `state`；业务拒绝返回 `response`（`ok:false`），不推进局面、不重置超时。请求未能路由到房间时只回一次 `error`。连接中断导致结果不明时先同步状态，不要盲目重发。

### 历史补齐

`GET /api/v1/rooms/{id}/state` 和 WebSocket `sync` 均返回当前完整视图。省略 `since_seq` 时只要快照，不补历史；指定时按原顺序补齐所有 `seq > since_seq` 的可见事件。`0` 不含序号 0，`-1` 包含序号 0。HTTP 游标须为单个十进制 `int64`，空值、重复、溢出或查询串转义错误返回 `400 BAD_MESSAGE`。

REST 将增量放在 `data.events`。WebSocket 先发 `state`，有可见增量再单独发 `events`，两者之间不会插入更新的房间推送。实时动作的事件则随同一次 `state` 发送，不重复旧事件。**同一 `seq` 可有多条事件**，应处理完整批次后再推进游标，不要按 `seq` 只留一条。

### 房间公屏

待席、对局中和终局仍在房间内的真人都能发言，不要求准备或轮到本人。服务端通过鉴权会话确定发言人和当前房间，校验两种请求的 `room_id`；离席或换房后，旧房请求返回 `NOT_IN_ROOM`，不会转发到新房。

```json
{ "type": "chat", "room_id": "r-1", "request_id": "c-1", "text": "  大家好！  " }
```

发言成功时先向原连接发 `response`（`request_id: "c-1"`、`ok: true`），再向本房间在线成员（含本人）推送：

```json
{ "type": "chat", "room_id": "r-1", "messages": [
  { "id": 1, "player_id": "p-1", "name": "玩家一", "text": "大家好！", "sent_at": "2026-12-12T08:00:00Z" }
] }
```

- 发言需要非空 `request_id`。纯文本去除两端空白后为 1～200 个 Unicode 码点，不允许内嵌换行、控制字符、双向排版控制符、零宽空格或 BOM。客户端按纯文本展示，不能作为 HTML 解析。
- 同一玩家在本房间每 5 秒最多成功发言 5 次；重连不重置。文本不合法或限流会收到 `response`（`ok: false`，`BAD_MESSAGE` 或 `RATE_LIMITED`），路由和字段类型错误使用 `error`，均带中文原因和可用的 `request_id`。失败不广播、不占消息编号。
- `id` 从 1 递增，不随开局或终局重置；`sent_at` 是服务端 RFC 3339 时间。加入或重连后发送 `{"type":"chat_sync","room_id":"r-1"}`，只有请求连接收到同格式 `chat`，最多最近 80 条，无历史时 `messages: []`。鉴权、入房及对局 `sync` 均不主动下发历史；客户端按房间和 `id` 合并去重。
- 公屏不进入大厅、REST、对局状态或事件，不影响对局 `seq`、可执行动作、回合时限及房间期限。历史仅存于房间内存，房间回收时一起清除。

### 连接关闭

| 关闭码 | 含义 |
| --- | --- |
| `4001` | 首条鉴权失败或超时 |
| `4002` | 消息不合法、被新连接替换或出站队列已满 |
| `4008` | 心跳超时 |
| `4009 ROOM_EXPIRED` | 房间到期，仅关闭当时绑定的成员连接；游客 token 仍有效 |

收到 `4009` 不要清除会话。可用原 token 重新鉴权，收到 `welcome` 后查询旧房若为 `404 ROOM_NOT_FOUND`，清除旧房记录并返回大厅。旧版 Web 对非 `4001` 自动重连的流程仍适用。

## 隐私边界

Core 的广播响应包含多个玩家视图；Server 必须在发送前拆分：

- 进行中的公开 `state` 不含隐藏身份。规则终局及认输结算公开全员角色简报和 HP，不公开他人的胜利条件、能力状态或私有记忆。
- `private` 只发给本人。完整 `pending`（包括题面、选项、`context`、`private_info`）只发给回答者；其他人只见 `waiting_for` 指明回答者，`pending` 为 `null`。终局不再提供询问。
- 私有事件只发给 `events[].to`。命莲寺 `klein_resolved` 的宣言只出现一次，公开保留 `player`、`direction`，只有递卡人与收卡人能看到 `card_id`。Server 按收件人选取事件版本，不下发 Core 的 `views` 或 `event_overrides`。由「南无三」获知身份的只有递卡人，不等于角色公开。
- 实时推送、`GET state`、`sync` 和终局回放使用相同的私有信息与事件过滤规则。

任何新增消息路径都必须经过相同分发边界。

## 超时与掉线

房间的 `turn_player` 指**当前行动者**：有询问时为回答者，否则是回合拥有者。每次成功推进后重新确定行动者。启用真人计时且行动者为在线真人时，`turn_deadline` 给出本次行动截止时间（RFC 3339）；断线冻结剩余时长并隐藏该字段，宽限内重连恢复剩余时长，不重新发满时限。宽限耗尽按掉线认输。

- **断线与离席**：按实际登记的上下线时间计算宽限，截止前重连不因房间排队误判，截止时或之后重连按掉线认输。开启真人计时时，主动离席仍按原宽限处理。关闭计时时，单纯掉线可以重连；已主动离席者不能回到进行中的房间，轮到其行动或回答询问时按掉线认输。
- **Bot** 只根据本席可见的信息、记忆和合法动作逐步决策，按自身胜利目标行动，不记真人超时次数。
- **真人超时** 使用独立的保守策略，能安全跳过则跳过，保命询问优先自救。枚举失败、没有合法动作或候选全部被拒绝均不记罚。
- 成功托管按操作前的回合归属计罚。每个自己的回合最多一次，额外回合独立计数；开局询问和他人回合的询问不计罚。本人成功操作后清零，连续达到 `TOURANKI_TIMEOUT_STRIKES` 次则认输。
- 同一步产生规则胜负时优先采用 Core 的 `state.result`。Server 判定的认输写在 `room.result`，`reason` 为 `conceded`，`cause` 为 `timeout` 或 `disconnect`，`conceder` 为认输者。即使底层 `state` 仍显示进行中，`room.phase: "finished"` 也表示房间已只读。

## v1 兼容与迁移

`frontend_protocol` 和 `core_protocol` 仍为 `1`。WebSocket 新增 `chat` 和 `chat_sync`；REST 路径与方法、三种 `phase`、动作 `response` → `state` 和 `sync` → `state` + 可选 `events` 的次序不变。`legal_actions`、`pending`、`attack_all` 和 `seed` 保持原类型；房间快照新增 `expires_at`、`seeded`，新增关闭码 `4009`。

- **配套更新 Web**：旧版即便输入框为空也会提交数值种子，服务端无法与手填写入区分，仍按可预测局处理。新版留空应省略 `seed`，不要依赖 `game_created.data.seed` 复盘。
- **按版本回放**：角色抽样修复会改变同一种子在旧剧本中的发牌，旧回放使用原 Core。运行中的旧对局不跨版本热载；攻击结算从一次触发布尔值改为按实际命中人数计数，这不是新增网络字段。
- **按本人视图操作**：暗置鵺不能直接使用恨弓，须先合法亮牌；核反应只可在真实投骰后按询问选择，不可自行提交骰面。小数或非法骰面、越权动作或视角、终局动作均会被拒绝。不要依赖他人的询问正文或非当事人的命莲寺卡号。

## 验证

```bash
go test ./...
```

测试使用真实 HTTP、WebSocket 和 Core，重点守护：鉴权、错误信封、房间生命周期、私有信息分发、重连补齐和超时托管。

## 目录

```text
cmd/touranki-server/  进程入口与端到端测试
internal/api/         对外 DTO
internal/config/      环境变量
internal/httpapi/     REST、中间件与 CORS
internal/room/        房间生命周期、Core 调用与超时托管
internal/session/     游客会话
internal/ws/          实时连接与消息投递
```

## 注意事项与已知限制

- `go.mod` 通过 `replace touranki-core => ../touranki-core` 使用相邻 Core；只检出 Server 不能独立构建。
- 默认使用进程内会话、房间与 Core 存储，没有持久化或跨进程共享；重启会丢失会话和对局。
- 目前使用游客 token，没有账号登录与 token 自动过期。token 就是身份，不能放进 URL 或日志，也不能泄露给其他玩家。
- 默认监听明文 HTTP；公网部署应由反向代理提供 HTTPS/WSS。
- Core 的审判员规则与未审核内容限制同样适用，见 [Core 引擎说明](https://github.com/HustCAteam/touranki-core/blob/go_dev_core/docs/engine.md)。

服务端只消费 Core 的公开 API；请求/响应与合法动作契约见 [Core 协议](https://github.com/HustCAteam/touranki-core/blob/go_dev_core/docs/engine.md#协议)。
