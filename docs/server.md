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
