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
- 回合超时、掉线宽限与自动托管。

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
| `TOURANKI_ALLOWED_ORIGINS` | 空 | CORS 白名单，逗号分隔；空值只允许同源 |
| `TOURANKI_TURN_TIMEOUT` | `60s` | 回合时限；`0` 关闭 |
| `TOURANKI_TIMEOUT_STRIKES` | `3` | 连续超时多少个自己的回合后认输 |
| `TOURANKI_DISCONNECT_GRACE` | `120s` | 行动者断线宽限 |

## 生产部署

游戏入口：[https://touranki.1037.games/](https://touranki.1037.games/)；计协主页：[https://hustca.cn/](https://hustca.cn/)。

运行服务统一由服务器 `/root/cateam/compose.yaml` 管理：

- `gateway`：Caddy，主机发布 TCP 80／404／443 与 UDP 443；临时 404 与标准 443 都转发到容器 443，按域名直接提供 HTTPS 页面，不进行 404 端口重定向。`/api/*` 与 `/healthz` 原路径代理到后端，支持 WSS。
- `touranki-server`：非 root、只读根文件系统，监听 Compose 内网 `:8080`，不向宿主机公开端口；`TOURANKI_ALLOWED_ORIGINS=https://touranki.1037.games`。
- 主页源文件保留在 `/root/mainpage/cateam`，发布文件在其 `public/`；游戏静态文件在 `/root/touranki/web/`。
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

主站使用 `gentoozh-theme v0.3.23` 模块叠加 Hextra 的原生样式，现已替换为计协品牌、资料与栏目，不再展示 Gentoo 示例社区内容。首页保留 Bento 结构；站点级 `layouts/` 适配计协数据、元信息、导航、页脚、共建方向和错误页，`assets/css/site.css` 承载 Logo 蓝绿主色生成的 Material 3 明暗配色、响应式搜索入口、素材尺寸与标题换行，不修改主题模块。活动示例、成员档案等未确定内容明确标为占位，素材来源记录在主站 `data/materials.yaml`。修改主站源码后，生成并提交 `public/`；`scripts/stage-mainpage.sh` 只读取远端 Git HEAD 的 `public/`，不覆盖源码或擅自运行 Hugo。主站 404 由 Caddy 的主站专用错误处理提供，游戏代理与端口映射不受影响。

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

已实测 HTTPS 页面、REST 入席／私有三人房／Bot 开局，以及独立 WSS 鉴权和心跳。`http://hustca.cn/` 返回阿里云 **Non-compliance ICP Filing** 拦截，HTTPS 当前可达不代表备案要求已满足；正式公开服务前须完成域名备案／接入备案。此限制不能由 SSH 或 Docker 配置解除。

### 临时 HTTPS 404 直出及备案后回切

当前 Compose 使用 `404:443` 和 `443:443`，两个公网端口复用 Caddy 的同一套域名路由及证书，均直接返回网页。80 保留原有 HTTP→HTTPS 规则，不改游戏后端或管理面板。

- 临时计协主页：[https://hustca.cn:404/](https://hustca.cn:404/)。
- 临时游戏入口：[https://touranki.1037.games:404/](https://touranki.1037.games:404/)。
- 标准 HTTPS 443 入口仍保留，兼容已有链接和客户端。

**404 必须使用 `https://`，不再使用之前的 `http://域名:404` 入口。** 真实浏览器已确认两个 404 页面直接返回 200，地址保持在 404，没有浏览器重定向。游戏通过 404 同源入席，REST 返回 200，`wss://touranki.1037.games:404/api/v1/ws` 的鉴权与心跳通过；安全环境有效，API 缓存项为零。

后端 `Config.OriginAllowed` 始终允许 Origin 与请求 Host（含端口）一致的同源请求，因此无需修改 `TOURANKI_ALLOWED_ORIGINS` 或重启后端。此次仅重建网关；后端／面板的容器 ID 和启动时间保持不变。

部署期间 SSH 22 在握手前超时，操作改由证书身份已核对的 Portainer 管理 API 执行宿主机原生 Docker／Compose 完成。临时维护容器已删除，没有改动 Docker／Compose 二进制、宿主机运行库或 SSH 配置。

备案／接入备案完成后回到标准端口：

1. 在本机 `compose.yaml` 删除临时的 `- "404:443"`，保留 80／443 与证书卷。
2. 删除 `scripts/deploy.sh` 的临时 404 入口提示，避免以后发布仍打印已撤销的入口。
3. 同步配置并只重建网关，不重建 Touranki 后端：

```bash
rsync -a compose.yaml cateam:/root/cateam/compose.yaml
ssh cateam 'docker compose --project-directory /root/cateam config --quiet && docker compose --project-directory /root/cateam up -d --no-build --pull never --no-deps gateway'
```

上述回切命令依赖 SSH 连通；若 SSH 尚未恢复，可通过 Portainer 管理 API 执行相同的原生 Compose 操作。不要为回切运行整套 `scripts/deploy.sh` 或重建整个外部编排，也不要删除数据卷，以免丢失正在进行的对局或证书。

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

除存活探针、创建会话和版本查询外，REST 请求携带（WebSocket 使用下述首条 `auth` 消息）：

```http
Authorization: Bearer <token>
```

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/healthz` | 存活探针 |
| `GET` | `/api/v1/version` | 协议版本 |
| `POST` | `/api/v1/sessions` | 创建游客会话 |
| `GET` | `/api/v1/rooms` | 列出等待中的公开房间 |
| `POST` | `/api/v1/rooms` | 创建房间 |
| `GET` | `/api/v1/rooms/{id}` | 房间快照 |
| `POST` | `/api/v1/rooms/{id}/join` | 加入房间 |
| `POST` | `/api/v1/rooms/{id}/ready` | 设置准备状态 |
| `POST` | `/api/v1/rooms/{id}/leave` | 原子解除成员关系；离席后同一会话可创建／加入别的房间 |
| `POST` | `/api/v1/rooms/{id}/start` | 房主开始对局 |
| `GET` | `/api/v1/rooms/{id}/state?since_seq=N` | 获取状态并补齐事件 |
| `WS` | `/api/v1/ws` | 实时状态与动作通道 |

房间阶段只有 `waiting`、`running`、`finished`。开局要求 3～8 名玩家且全员准备。

## WebSocket

连接后 5 秒内发送第一条消息：

```json
{ "type": "auth", "token": "tk_..." }
```

客户端消息：

| `type` | 字段 | 作用 |
| --- | --- | --- |
| `auth` | `token` | 鉴权并自动订阅所在房间 |
| `action` | `request_id`, `action` | 原样提交 Core 动作 |
| `sync` | `since_seq?` | 获取全量状态并补齐较新的事件 |
| `ping` | `ts?` | 心跳 |

服务端消息：

| `type` | 内容 |
| --- | --- |
| `welcome` | 玩家身份与协议版本 |
| `room` | 房间整体快照 |
| `state` | 当前玩家可见的状态、私有数据、询问和合法动作；实时动作附带同序号的 `events`，与状态原子发送 |
| `events` | `sync` 回补的可见历史增量，仅用于日志，不是实时演出帧 |
| `response` | 动作接收结果 |
| `error` | 连接级错误 |
| `pong` | 心跳回应 |

前端只渲染 `legal_actions` 并原样回发，不应复制 Core 规则。
实时分发过滤掉 Core 响应中的旧序号事件，避免客户端在后续动作中重播开局／旧回合。`GET state` 与 `sync` 仍按请求的历史范围回补。

## 隐私边界

Core 的广播响应包含多个玩家视图；Server 必须在发送前拆分：

- `state` 在进行中可广播但不含隐藏身份；终局重新查询 Core 的公开终局状态，向所有玩家公布全员角色简报，不公开胜利条件、能力或私有记忆；
- `views[player].private` 只发给对应玩家；
- `pending.context` 与 `pending.private_info` 只发给 `pending.player`；
- 私有事件只发给 `events[].to`；
- `GET state` 与 `sync` 也必须执行相同过滤，终局的 `legal_actions` 恒为 `[]`。

任何新增消息路径都必须经过相同分发边界。

## 超时与掉线

- 在线行动者超时后，Server 从 Core 提供的合法动作中选择保守动作；
- 同一回合内多次托管只记一次超时；玩家成功操作后清零；
- 到达 `TOURANKI_TIMEOUT_STRIKES` 后认输；
- 行动者断线时暂停计时，宽限耗尽后按掉线认输；
- Server 的认输结果写入房间，Core 的规则胜负状态不被伪造。
- 玩家主动离开进行中或已结束的房间时，Server 立即删除当前成员关系与 `byPlayer` 映射；Core 内的历史席位继续结算，但房间成员列表不再保留该玩家，玩家可立即创建或加入其他房间。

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
- 目前使用游客 token，没有账号登录与 token 自动过期；`expires_at` 为 `null`。token 就是身份，不能放进 URL 或日志，也不能泄露给其他玩家。
- 默认只允许同源浏览器请求；直连其他来源时须配置 `TOURANKI_ALLOWED_ORIGINS`，同时约束 REST CORS 和 WebSocket 握手。无 Origin 的非浏览器请求不受该白名单限制。
- 默认监听明文 HTTP；公网部署应由反向代理提供 HTTPS/WSS。
- Core 的审判员规则与未审核内容限制同样适用，见 [Core 引擎说明](https://github.com/HustCAteam/touranki-core/blob/go_dev_core/docs/engine.md)。

服务端只消费 Core 的公开 API；请求/响应与合法动作契约见 [Core 协议](https://github.com/HustCAteam/touranki-core/blob/go_dev_core/docs/engine.md#协议)。
