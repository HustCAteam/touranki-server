# touranki-server

> Go 编写的游戏服务器：**Core 的权威客户端**，同时是**前端等调用方的唯一入口**。
>
> 本 README 是 **Server ↔ 前端调用约定**的唯一真源；任何协议变更必须先改本文件、再改代码（见 `.pi/agent/AGENTS.md` 与 `.pi/skills/touranki-format.md`）。
>
> 版本：v1（frontend_protocol = 1）· 2026-09-13 初稿
>
> 实现状态（2026-09-18）：REST + WebSocket v1 已落地 —— `internal/{config,session,room,httpapi,ws}` 与 `cmd/touranki-server`，
> 隐藏信息分发由端到端测试守护（`cmd/touranki-server/main_test.go` 走真 HTTP + 真 WebSocket + 真 Core）。
> Core 仍通过 `replace touranki-core => ../touranki-core` 接入（OPEN-1 未定）。

---

## 1. 定位与边界

**Server 负责**（全部为 Go）：

1. 房间与对局生命周期：大厅、创建 / 加入 / 离开 / 开始、结算后的收尾；
2. 玩家会话与鉴权：游客 token、连接管理、在线状态；
3. 调用 Core：以 Go 库方式调用 `tourankicore`，把玩家的操作转发给 Core；
4. 消息分发与推送：把 Core 的响应按**玩家可见性**过滤后分发给前端；
5. 断线重连：基于 `seq` 的增量补齐；
6. 对外接口：HTTP + WebSocket（本文件规定）。

**Server 绝不负责**：

- ❌ 任何游戏规则判断（合法性、时机、射程、胜负……全部由 Core 判定）；
- ❌ 直接读写对局状态（`model.Game` 只由 Core 持有）；
- ❌ 渲染 UI、决定前端展示什么（只提供数据与 `pending.options`）。

**与 Core 的关系**：进程内 Go 库调用，不走进程间通信 / RPC。

```
Web 前端 ──HTTP / WebSocket──> touranki-server（Go，权威客户端）──Go 库调用（JSON bytes）──> touranki-core（Go，规则与状态）
```

- Server 只允许 import Core 根包 `tourankicore`，**禁止** import `touranki-core/internal/...`。

---

## 2. Core 调用约定（内部）

```go
core := tourankicore.New(tourankicore.Options{Logger: logger})

// req / resp 都是 JSON 字节；同一 game_id 的操作由 Core 串行执行
resp, err := core.Handle(ctx, req)
```

- 请求信封与 action 定义以 `touranki-core/README.md` 为准（`protocol: 1`）。
- Server 转发玩家操作时，把 Core 请求拼装为：
  - `protocol: 1`：Core 协议版本；
  - `request_id`：前端提供，原样带入；
  - `game_id`：Server 生成并持有，**不信任前端**；
  - `from`：由会话绑定的 `player_id` 注入，**不信任前端**；
  - `action`：前端传来的 action 对象原样使用。
- 对局生命周期：房间 `waiting` 阶段不建 Core 对局；房主点「开始」时，Server 依次调用 Core `create` → `start`，之后房间进入 `running`。
- 响应分发规则（关键）：
  - `state`（公开状态）→ 房间内广播；
  - `views[p]` → 只发给 p；
  - `pending` → 只发给 `pending.player`，其他人为 `null`；
  - `events`：`visibility: "public"` 广播；`visibility: "private"` 只发给 `to` 列表中的玩家。

---

## 3. 仓库结构

```
touranki-server/
├── go.mod                        # module touranki-server；require + replace touranki-core => ../touranki-core（OPEN-1）
├── cmd/
│   └── touranki-server/
│       ├── main.go               # 组装：配置、日志、Core、房间、HTTP/WS 服务与优雅停机
│       └── main_test.go          # 端到端验收：真 HTTP + 真 WebSocket + 真 Core
├── internal/
│   ├── api/                      # 前端协议 DTO（信封、错误码、房间快照、WS 消息）
│   ├── config/                   # 配置读取（环境变量 + 来源白名单判断）
│   ├── httpapi/                  # REST 处理器、响应封装、中间件（鉴权 / CORS / 日志）
│   ├── ws/                       # WebSocket 握手、鉴权、心跳、连接注册与投递
│   ├── room/                     # 房间生命周期、Core 调用（含 panic 兜底）与按收件人分发
│   └── session/                  # 游客会话、token 与在线状态
└── README.md                     # 本文件：Server 协议真源
```

> Core 的黄金用例在 `touranki-core/test/scenarios/`；本仓不重复固化 Core 的规则输出，
> 只测「Server 自己的契约」：信封、鉴权、错误码映射、分发可见性与重连补齐。

---

## 4. 前端接口总则

### 4.1 基础约定

| 项目 | 约定 |
| :--- | :--- |
| 传输 | HTTP/1.1+（REST）+ WebSocket（实时通道）；生产环境必须 HTTPS / WSS |
| 前缀 | 业务接口统一 `/api/v1` |
| 编码 | UTF-8 JSON；字段一律 `snake_case` |
| 时间 | RFC3339 UTC，如 `2026-09-13T12:00:00Z` |
| id | 均为字符串；**前端不得解析 id 内部结构**（`p-` 玩家、`r-` 房间、`g-` 对局、`c-` 前端请求） |
| 鉴权 | HTTP：`Authorization: Bearer <token>`；WS：握手后首条 `auth` 消息（见 6.2） |
| 错误 | HTTP 统一 `{"ok":false,"error":{...}}`；WS 用 `response` / `error` 消息（见 9） |
| 幂等 | 服务端推送带 `seq`，前端按 `seq` 去重；`room` 消息是整体快照，直接覆盖本地 |

### 4.2 HTTP 响应信封

成功：

```json
{ "ok": true, "data": { "...": "接口各自定义" } }
```

失败：

```json
{ "ok": false, "error": { "code": "ROOM_FULL", "message": "room is full" } }
```

### 4.3 前端不需要懂规则

「现在该谁操作、有哪些合法选项」完全由数据决定：

- 对局步骤看 `state.turn.step`；
- 需要玩家决策时，服务端会推 `state.pending`（仅发给该玩家）；
- 前端只渲染 `pending.options[].label`，把 `options[].value` 通过 `action` 或 `respond` 发回即可，**不要自行推断规则**。

---

## 5. HTTP 接口

| 方法 | 路径 | 鉴权 | 说明 |
| :--- | :--- | :---: | :--- |
| GET | `/healthz` | 否 | 存活探针，返回 `{"status":"ok"}`（不含信封） |
| GET | `/api/v1/version` | 否 | 版本信息，见 10 节 |
| POST | `/api/v1/sessions` | 否 | 创建游客会话，见 5.1 |
| GET | `/api/v1/rooms` | 是 | 房间列表（默认只列 `waiting` 的公开房） |
| POST | `/api/v1/rooms` | 是 | 创建房间（创建者成为房主并加入），见 5.2 |
| GET | `/api/v1/rooms/{room_id}` | 是 | 房间详情（返回 `room` 对象） |
| POST | `/api/v1/rooms/{room_id}/join` | 是 | 加入房间 |
| POST | `/api/v1/rooms/{room_id}/ready` | 是 | 设置自己的准备标记：`{"ready": true\|false}`（准备阶段） |
| POST | `/api/v1/rooms/{room_id}/leave` | 是 | 离开房间（对局中的离开语义待定，见 AGENTS.md OPEN-10） |
| POST | `/api/v1/rooms/{room_id}/start` | 房主 | 开始对局（Server 调 Core `create` + `start`） |
| GET | `/api/v1/rooms/{room_id}/state?since_seq=` | 是（房间成员） | 全量状态 + 自己可见的增量事件，见 5.4 |
| WS | `/api/v1/ws` | `auth` 消息 | 实时通道，见 6 节 |

`GET /api/v1/rooms` 的 `data` 形状为 `{"rooms": [...]}`（无房间时 `[]`）；列表只含 `waiting` 且 `is_public` 的房间，按创建时间升序。其余接口的 `data` 就是各自定义的对象。

### 5.1 创建会话

```json
// → POST /api/v1/sessions
{ "name": "灵梦控" }

// ← 200
{ "ok": true, "data": {
    "player_id": "p-9f2c",
    "token": "tk_...",
    "name": "灵梦控",
    "expires_at": null
} }
```

- v1 只支持游客会话（无密码）；`token` 由前端自行保存（如 localStorage）；
- 同一 `player_id` 同一时间最多在一个房间内。

### 5.2 创建房间

```json
// → POST /api/v1/rooms
{
  "name": "周末局",
  "max_players": 8,
  "is_public": true,
  "ruleset": {
    "mode": "normal",
    "abilities": true,
    "reveal_condition": false,
    "short_time": false,
    "no_deck_refill": false,
    "hime_kome_adjust": false
  },
  "seed": null
}
```

- `ruleset` 字段与取值以 `touranki-core/README.md` 4.3 为准，Server 只做字段级校验；
- `seed` 为 `null` 时由 Core 随机生成并记录在 `game_created` 事件里；调试对局可指定固定种子；
- 人数上限按 Core 支持范围 3～8（`max_players` 默认 8）；开始前人数 < 3 不允许开始。

### 5.3 `room` 对象

```json
{
  "room_id": "r-1a2b",
  "name": "周末局",
  "phase": "waiting",
  "host_player_id": "p-9f2c",
  "max_players": 8,
  "is_public": true,
  "players": [
    { "player_id": "p-9f2c", "name": "灵梦控", "seat": 0, "online": true, "ready": true }
  ],
  "ruleset": { "mode": "normal", "abilities": true, "reveal_condition": false,
               "short_time": false, "no_deck_refill": false, "hime_kome_adjust": false },
  "game_id": null,
  "created_at": "2026-09-13T12:00:00Z",
  "started_at": null,
  "finished_at": null,
  "turn_player": null,
  "turn_deadline": null,
  "result": null
}
```

- `phase`：`waiting`（大厅）/ `running`（对局中）/ `finished`（已结束）；
- `seat` 按加入顺序 0 起分配，决定座位与行动顺序；
- `online` 随 WS 连接 / 断开更新；
- `game_id` 在 `running` / `finished` 阶段非 `null`；
- `ready`：准备标记，准备阶段由玩家自己设置（见 5.5「准备与开局」）；
- `turn_player` / `turn_deadline`：当前需要行动的人与该回合的时限（RFC3339）。行动者掉线、
  对局未进行或关闭了回合计时时省略 `turn_deadline`（前端应显示「等待重连」而不是倒计时）；
- `result`：**Server 侧**的对局结论（目前只有认输：`{"reason":"conceded","cause":"timeout|disconnect",
  "conceder":"p-9f2c","at":"..."}`）。规则意义上的胜负仍以 `state.result` 为准。

### 5.5 准备与开局（OPEN-10）

- 每名玩家用 `POST /api/v1/rooms/{room_id}/ready` 设置自己的准备标记；新加入的玩家默认未准备。
- 房主用 `POST /api/v1/rooms/{room_id}/start` 开局，**要求至少在座 3 人且全员已准备**，
  否则返回 `ROOM_NOT_READY`。
- 开局后回合计时启动：默认每个回合 60 秒，行动者为**在线**玩家时计时；超时由 Server
  替该玩家走一步合法动作。代打按**候选动作依次尝试**，取第一个被 Core 接受的：
  有 `pending` 时回应（**`yes_no` 取最后一个选项＝不使用**：替挂机玩家代打不该花掉他的一次性
  能力，有些能力还会打到他自己，例如核反应失控；其余询问取第一个选项）；否则移动步骤掷骰、场所步骤 `pass`、攻击步骤先 `pass`、
  再逐个尝试 Core 状态里给出的合法攻击目标（`state.turn.legal_attack_targets`），最后是
  「射程内全体」（持「歌仙与动物」时必须正好命中全体，单目标会被 Core 拒绝）。持「火の鳥」
  或公开后的琪露诺**只要有可能就必须攻击**，此时 `pass` 会被 Core 拒绝，必须替他打出攻击。
- 只有当代打**真的打出了一个动作**才记该玩家一次超时；所有候选都被拒（或该步骤没有候选）
  时只顺延时限并记警告，不计数 —— 避免「因为服务器不会打而判玩家认输」。
- 同一名玩家的**连续超时**按「自己的回合」计数：同一个回合内的多次超时只记 1 次，玩家自己
  成功行动后清零；累计 3 次判该玩家认输。
- 行动者掉线时暂停计时，宽限 120 秒；宽限内重连则恢复计时，宽限用完按掉线判认输。
- 判认输即房间进入 `finished` 并写入 `result`；Core 的 `state.result` 保持原样（规则胜负未变）。

### 5.4 状态查询（含断线补齐）

```
GET /api/v1/rooms/{room_id}/state?since_seq=42
```

- `since_seq` 可选；不传时只返回全量状态。
- 返回 `data`：`room`、`seq`、`state`、`private`、`pending`、`legal_actions`、`waiting_for`、`events`
  （字段含义与 6.3 的 WS 消息一致）。
  `events` 只在带 `since_seq` 时出现（**`since_seq=0` 即「补齐自己可见的全部历史事件」**，前端进房、
  刷新后据此回放卷物）；不带 `since_seq` 时该字段省略。
- `legal_actions` 是**该收件人此刻可以合法提交的全部 action**（Core 按收件人枚举，见 Core README §2 的
  `LegalActions`）：
  元素形状与 `action` 完全一致，前端原样回发即可（`request_id` 自行补）；空数组 `[]` 表示此刻只能等待
  （例如别人正在处理 `pending` 询问）。`waiting_for` 是当前 `pending` 询问的归属玩家，没有询问时省略。
  两者都按收件人算 —— 询问归属者能回应、其他人只能等待，因此**同一房间不同玩家拿到的列表不同**。

---

## 6. WebSocket 实时通道

### 6.1 连接

- 地址：`/api/v1/ws`；
- 浏览器 WebSocket API 无法自定义请求头，因此**不用** `Authorization` 头，改用握手后首条 `auth` 消息；
- 鉴权前不接受任何其它消息；连接后 **5 秒**内未完成 `auth` 则关闭（close code `4001`）。

### 6.2 鉴权与订阅

```json
// → 客户端首条消息
{ "type": "auth", "token": "tk_..." }

// ← 服务端
{ "type": "welcome", "player_id": "p-9f2c", "name": "灵梦控",
  "frontend_protocol": 1, "server_time": "2026-09-13T12:00:00Z" }
```

- `auth` 成功后，若该玩家已在某房间内，连接**自动订阅**该房间：服务端立即补发一份完整 `room` + `state`，无需额外订阅消息；
- 一位玩家同时只保留一条实时连接（新连接会顶掉旧连接）。

### 6.3 消息一览

**客户端 → 服务端**

| `type` | 字段 | 说明 |
| :--- | :--- | :--- |
| `auth` | `token` | 必须为首条；超时/失败关闭连接 |
| `action` | `request_id`、`action` | 对局操作；`action` 就是 Core 的 action（不含 `protocol` / `game_id` / `from`） |
| `sync` | `since_seq`（可选） | 重连补齐：要 `seq > since_seq` 的事件；不传则只要全量状态 |
| `ping` | `ts`（可选） | 心跳 |

**服务端 → 客户端**

| `type` | 字段 | 说明 |
| :--- | :--- | :--- |
| `welcome` | `player_id`、`name`、`frontend_protocol`、`server_time` | 鉴权成功 |
| `room` | `room` | 房间快照（成员 / 在线 / 阶段变化） |
| `state` | `seq`、`state`、`private`、`pending`、`legal_actions`、`waiting_for` | 对局全量快照；`private` / `pending` 只含**本人**信息，没有时为 `null`；`legal_actions` 是**本人**此刻可提交的全部 action（空数组＝只能等待），`waiting_for` 是当前询问的归属玩家（无询问时省略） |
| `events` | `seq`、`events` | 本人可见的增量事件（public + 发给本人的 private） |
| `response` | `request_id`、`ok`、`error` | 对某条 `action` 的应答（不入状态） |
| `pong` | `ts` | 心跳应答 |
| `error` | `code`、`message`、`request_id?` | 连接级错误（如消息格式不合法） |

### 6.4 `action` 示例

```json
// → 移动（掷骰）
{ "type": "action", "request_id": "c-0001", "action": { "type": "move", "mode": "dice" } }

// ← 应答（Server → Core → Server，仅表示已处理）
{ "type": "response", "request_id": "c-0001", "ok": true, "error": null }

// ← 状态与事件（按可见性分发给房间内各玩家）
{ "type": "state", "seq": 7,
  "state": { "phase": "running", "turn": { "player": "p-9f2c", "step": "area", "extra_turns": 0 } },
  "private": { "role_card": { "id": "reimu", "name": "博丽灵梦", "camp": "jiki", "hp": 11 } },
  "pending": null,
  "legal_actions": [
    { "type": "area", "place": "eientei", "mode": "damage", "target": "p-3" },
    { "type": "area", "place": "eientei", "mode": "heal", "target": "p-9f2c" },
    { "type": "pass" }
  ] }
```

- `legal_actions` / `waiting_for` **按收件人算**：上例是行动者收到的；同一时刻房间里的其他人收到的是
  `"legal_actions": []`（只能等待，除非他们自己有 `pending` 要回应）；
- `waiting_for` 只在存在 `pending` 询问时出现，值为该询问的归属玩家（如 `"waiting_for": "p-3"`）；
  没有询问时该字段省略（等价于空串）；
- 前端只需渲染 `legal_actions` 里的操作，把它们**原样**作为 `action` 发回（`request_id` 自行补充），
  不需要自己判断规则、也不需要靠试错 —— 列表里的每一条都保证会被 Core 接受。

```json
// → 回应待处理选择
{ "type": "action", "request_id": "c-0002",
  "action": { "type": "respond", "prompt_id": "pr-2", "value": 2 } }

// → 放弃可选步骤
{ "type": "action", "request_id": "c-0003", "action": { "type": "pass" } }
```

- `action.type` 及参数以 Core README 4.2 为准（`create` / `start` / `abort` 不对前端开放，由 Server 内部调用）；
- `respond` 的 `value` 必须取自 `pending.options[].value`；
- 失败的 action 回复：`{"type":"response","request_id":"c-0002","ok":false,"error":{"code":"WRONG_PROMPT","message":"..."}}`，**不改变任何状态**。

### 6.5 推送顺序与去重

- 每条连接内的消息按服务端产生顺序发送；`response` 先于该操作引起的 `state` / `events`；
- 每次行动后服务端还会推一份 `room` 快照（用于刷新 `turn_deadline` 等回合信息）；
  倒计时由前端用绝对时间自行渲染，服务端不按秒推送；
- `seq` 来自 Core，对局内单调递增；`state.seq` 与 `events[].seq` 可用于去重；
- 重连流程：重新 `auth` → 收 `welcome`（含房间快照）→ 可选发 `sync {since_seq}` → 服务端补发 `state` 与遗漏的 `events`。

### 6.6 心跳与关闭码

- 客户端建议每 **30 秒**发一次 `ping`；服务端 **90 秒**未收到任何消息则关闭连接；
- 关闭码：`4001` 未鉴权 / 鉴权超时；`4002` 消息不合法（格式错误、超限）；`4008` 心跳超时。

---

## 7. 消息分发与隐私（最关键的一节）

| 信息 | 可见范围 |
| :--- | :--- |
| `state`（公开对局状态）、`room`、`public` 事件 | 房间内广播 |
| `private`（角色卡、命莲寺记忆、能力状态） | 只发给本人 |
| `pending`（含 `private_info`） | 只发给 `pending.player` |
| `private` 事件 | 只发给 `to` 列表中的玩家 |
| Core 真值 / 他人视图 / `debug` 输出 / 命莲寺弃牌堆内容 | **任何人都不可见**，永不下发 |

实现要求（编码规范 V-4）：

- 分发函数必须显式接收「收件人」，禁止走「整体广播 Core 响应」的捷径；
- 前端可自行在界面上展示「正在等待某玩家操作」，但该信息只能来自公开状态（`turn.player` / `turn.step`），不能来自他人的 `pending`。

---

## 8. 鉴权与会话

- v1 为**游客 token**：`POST /api/v1/sessions` 发放，长期有效（`expires_at: null`），无密码（正式账号体系见 AGENTS.md OPEN-9）；
- HTTP：每个业务请求带 `Authorization: Bearer <token>`；
- WS：`auth` 消息携带 token；
- token 即身份：不得在 URL、日志正文中泄露；生产环境必须 WSS；
- 所有「我是谁」的判断只以 token 为准，前端传的 `player_id` 一律忽略。

---

## 9. 错误码

### 9.1 Server 自有错误码（HTTP 层与连接层）

| `code` | HTTP | 场景 |
| :--- | :---: | :--- |
| `BAD_MESSAGE` | 400 | 消息 / 字段格式不合法 |
| `UNAUTHORIZED` | 401 | 缺少或无效 token |
| `FORBIDDEN` | 403 | 权限不足（如非房主开始对局） |
| `ROOM_NOT_FOUND` | 404 | 房间不存在 |
| `ROOM_FULL` | 409 | 房间已满 |
| `ROOM_STARTED` | 409 | 对局已开始，不能再加入 / 改配置 |
| `ROOM_NOT_READY` | 409 | 还有玩家没有准备，不能开局 |
| `ALREADY_IN_ROOM` | 409 | 已在其它房间（同时只能在一个房间） |
| `NOT_IN_ROOM` | 409 | 不在该房间内 |
| `NOT_HOST` | 403 | 仅房主可操作 |
| `PROTOCOL_VERSION_MISMATCH` | 426 | `frontend_protocol` 不匹配 |
| `RATE_LIMITED` | 429 | 频率超限（可选实现） |
| `INTERNAL` | 500 | Server 内部错误（不透传细节） |

### 9.2 Core 错误码

WS `action` 的失败直接在 `response.error` 中返回 Core 的错误码（如 `ILLEGAL_ACTION`、`NOT_YOUR_TURN`、`WRONG_PROMPT`、`INVALID_OPTION`、`NO_PENDING`），完整清单见 `touranki-core/README.md` 5.6；Server 原样转发，不翻译、不吞掉。

新增任何错误码：先改本文件（登记），再改代码。

---

## 10. 版本与兼容

```json
// → GET /api/v1/version
{ "ok": true, "data": {
    "server": "0.1.0",
    "frontend_protocol": 1,
    "core_protocol": 1
} }
```

- `frontend_protocol`：本文件的协议版本，破坏性变更时 +1；
- `core_protocol`：Core 的 `protocol` 字段，由 Core 决定；
- 前端启动时应检查 `frontend_protocol`；不匹配则提示刷新（服务器通过 `PROTOCOL_VERSION_MISMATCH` 拒绝不兼容连接）。

---

## 11. 开发、配置与测试

- Go 版本与 Core 保持一致（当前 go 1.27）；
- Core 引用：`go.mod` 中 `require` + `replace touranki-core => ../touranki-core`（最终方式见 AGENTS.md OPEN-1）；两个仓必须并排放在同一目录；
- 启动：`go run ./cmd/touranki-server`；
- 检查：`gofmt -l .`（应为空）、`go vet ./...`、`go test -race ./...`；
- 端到端验收（真 HTTP + 真 WebSocket + 真 Core）：`go test -v -run TestFullGameOverRealSockets ./cmd/touranki-server/`；
- 本机冒烟：启动后 `curl -s localhost:8080/healthz` 应返回 `{"status":"ok"}`，`curl -s localhost:8080/api/v1/version` 应返回 `frontend_protocol` 与 `core_protocol`；
- 请求体上限 1 MiB，超限返回 400 `BAD_MESSAGE`（与其它格式错误一致，便于前端统一处理）。

实现细节中 README 未规定、由代码固定的选择：

| 位置 | 选择 |
| :--- | :--- |
| 未知路径 / 方法不符 | 未知路径 404、已知路径的错误方法 405，两者都用 `BAD_MESSAGE` 信封 |
| `INTERNAL` | HTTP 层把消息统一替换为「服务器内部错误」，真实原因只进日志（§9.1 不透传细节） |
| `POST /api/v1/rooms` 的 `ruleset` | 只校验它是 JSON 对象，字节原样透传；缺省或 `null` 时补齐为 `{}`（Core 对缺失 ruleset 会 panic） |
| 离开房间（OPEN-10） | 未开局：移除席位、重排座位、房主移交、空房删除；进行中：只标记离线并保留席位 |
| 每位玩家的连接 | 同时只保留一条实时连接，新连接顶掉旧连接（§6.2） |
| 回合计时（OPEN-10） | 只对「在线行动者」计时；超时由 Server 代打一步合法动作（合法性仍由 Core 判定） |
| 超时计数（OPEN-10） | 按玩家自己的回合计：同一回合内多次超时只记 1 次，玩家自己行动后清零 |
| 认输（OPEN-10） | 房间进入 `finished` 并写 `Room.Result`；Core 的 `state.result` 不变（Server 侧结论） |

环境变量（v1 初始化值）：

| 变量 | 默认 | 说明 |
| :--- | :--- | :--- |
| `TOURANKI_ADDR` | `:8080` | 监听地址 |
| `TOURANKI_LOG_LEVEL` | `info` | debug / info / warn / error |
| `TOURANKI_LOG_FORMAT` | `json` | json / console |
| `TOURANKI_ALLOWED_ORIGINS` | 空（同源） | CORS 白名单，逗号分隔；开发环境可设 `http://localhost:5173` |
| `TOURANKI_TURN_TIMEOUT` | `60s` | 单个回合的时限；`0` 关闭回合计时（Go duration 语法） |
| `TOURANKI_TIMEOUT_STRIKES` | `3` | 判认输所需的连续超时次数（按玩家自己的回合计） |
| `TOURANKI_DISCONNECT_GRACE` | `120s` | 行动者掉线后的宽限时间，期间暂停计时 |

---

## 12. 待定事项（Server 相关）

| 编号 | 事项 | 状态 |
| :--- | :--- | :--- |
| OPEN-1 | Core 的 module 接入方式（replace / 发布路径） | 待定 |
| OPEN-5 | 对局持久化（Server 是否提供落盘 Store） | 待定 |
| OPEN-9 | 正式账号体系（替代游客 token） | 待定 |
| OPEN-10 | 房间规则：准备流程、回合计时、掉线宽限 / 认输语义 | **已落地**：准备流程与开局门槛、回合计时与超时代打、掉线宽限、认输结算见 §5.5 与 §11 表；「认输」目前只在 Server 侧成立（Core 无对应动作） |
| OPEN-11 | 观战与回放通道 | 待定；Core 协议已预留观战查询语义（`state` 的 `viewer` 非对局玩家时仅返回公开信息，见 Core README 4.9） |

> 其余项目级待定项见 `.pi/agent/AGENTS.md` 第八节。本文件新增的未决协议细节也登记到上表（编号沿用 OPEN 序列）。

---

## 变更记录

| 版本 | 日期 | 变更 | 作者 |
| :---: | :---: | :--- | :---: |
| v0.1 | 2026-09-13 | 初稿：定位边界、Core 调用约定、HTTP / WS 协议、分发与隐私规则、错误码、版本策略 | 一撮灰 |
| v0.7 | 2026-09-20 | state 消息与 `GET /state` 新增 `legal_actions`（Core 按收件人枚举的「此刻可提交的全部 action」，空数组＝只能等待）与 `waiting_for`（当前 `pending` 的归属玩家）：前端只按这份列表提供操作、原样回发，不再复制规则或试错（§5.4、§6.3、§6.4） | Nakanomk |
| v0.6 | 2026-09-19 | 移除内嵌调试客户端（`cmd/touranki-server/web/`、`Deps.Static`、`GET /` 静态托管）：它只用于本轮后端验证，正式前端另起仓库；`/api/` 路径行为完全不变 | Nakanomk |
| v0.5 | 2026-09-19 | 超时代打改为「候选动作依次尝试」（按 `state.turn.legal_attack_targets` 组目标、「射程内全体」兜底、「必须攻击」时替玩家打出攻击），且只有 Core **真的接受**该动作才记超时；`GET /` 的调试客户端默认不再全知、输入不全会就地提示 | Nakanomk |
| v0.4 | 2026-09-19 | 内嵌调试客户端与静态托管（§5.6、OPEN-12）：`GET /` 托管 `cmd/touranki-server/web/`，一页热座试玩；根路径只影响未注册路径，`/api/` 前缀行为不变 | Nakanomk |
| v0.3 | 2026-09-19 | OPEN-10：准备流程与开局门槛（`/ready`、`ROOM_NOT_READY`）、回合计时与超时代打、掉线宽限、认输结算；`room` 对象新增 `ready` / `turn_player` / `turn_deadline` / `result`，新增三个计时环境变量 | Nakanomk |
| v0.2 | 2026-09-18 | 落地 v1 实现：新增 `internal/{api,config,session,room,httpapi,ws}` 与 `cmd/touranki-server`；补 §3 实际结构、§11 验收命令与未定项选择 | Nakanomk |
