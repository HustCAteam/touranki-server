// Package httpapi 实现前端可见的 HTTP 接口：路由、鉴权、CORS 与响应信封
// （docs/server.md）。
//
// 注意事项：本包只做协议层的事——字段格式校验、身份识别、错误码到 HTTP 状态的映射
// 与响应封装。游戏规则、对局状态与可见性分发都不在这里（docs/server.md）；房间能力
// 由 Rooms 接口注入，本包不感知房间管理器的实现。
package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"touranki-server/internal/api"
	"touranki-server/internal/config"
	"touranki-server/internal/session"
)

// ServerVersion 是 GET /api/v1/version 的 server 字段（docs/server.md）。
const ServerVersion = "0.1.0"

// MaxBodyBytes 是 HTTP 请求体的字节上限。
//
// 注意事项：docs/server.md 未规定数值；1 MiB 足以容纳任何合法请求（含完整 ruleset），
// 超过即按 BAD_MESSAGE 拒绝，避免无界读入。
const MaxBodyBytes = 1 << 20

// 房间参数取值范围（docs/server.md：人数 3～8、默认 8；房间名 1～32 字符）。
const (
	minRoomPlayers     = 3
	maxRoomPlayers     = 8
	defaultRoomPlayers = 8
	roomNameMaxRunes   = 32
)

// Rooms 是本包需要的房间管理能力（由 internal/room 实现并注入）。
//
// 注意事项：Go 惯例是在使用方声明接口——HTTP 层只依赖这些方法，测试可用内存替身
// 替换，房间内部实现不会泄漏进来。
type Rooms interface {
	// Create 创建房间，创建者成为房主并加入；ruleset 原样转发（docs/server.md）。
	Create(hostPlayerID, name string, maxPlayers int, isPublic bool, ruleset json.RawMessage, seed *int64) (*api.Room, *api.Error)
	// Join 加入房间。
	Join(roomID, playerID string) (*api.Room, *api.Error)
	// Leave 离开房间。
	Leave(roomID, playerID string) (*api.Room, *api.Error)
	// Ready 设置玩家的准备标记（仅准备阶段）。
	Ready(roomID, playerID string, ready bool) (*api.Room, *api.Error)
	// SetBots 调整测试 Bot 数量，仅房主可用。
	SetBots(roomID, playerID string, count int) (*api.Room, *api.Error)
	// Start 开始对局，仅有房主可调用（docs/server.md）；要求全员已准备。
	Start(roomID, playerID string) (*api.Room, *api.Error)
	// Snapshot 返回房间快照。
	Snapshot(roomID string) (*api.Room, *api.Error)
	// List 返回房间列表（默认只列 waiting 的公开房）。
	List() []*api.Room
	// State 返回全量状态与该玩家可见的增量事件；sinceSeq 为 nil 表示只要全量状态。
	State(roomID, playerID string, sinceSeq *int64) (*api.RoomState, *api.Error)
}

// Deps 是 New 的依赖集合。
type Deps struct {
	// Config 是运行配置；其中 AllowedOrigins 决定 CORS 白名单（docs/server.md）。
	Config config.Config
	// Sessions 是会话表，提供 token → 玩家 的映射（docs/server.md）。
	Sessions *session.Store
	// Rooms 是房间管理器。
	Rooms Rooms
	// WS 是 WebSocket 处理器，挂载在 /api/v1/ws；握手 Origin 校验与 auth 消息
	// 由它自己负责（docs/server.md）。
	//
	// 注意事项：为 nil 时该路径返回 INTERNAL，便于只测 REST 的场景。
	WS http.Handler
	// Logger 是日志器；为 nil 时退化为不输出。
	Logger *zap.Logger
	// Now 是取当前时间的函数；为 nil 时取 time.Now（测试可注入固定时钟）。
	Now func() time.Time
}

// handler 持有全部依赖，方法即路由处理器。
type handler struct {
	cfg      config.Config
	sessions *session.Store
	rooms    Rooms
	log      *zap.Logger
	now      func() time.Time
}

// New 组装 REST 路由与中间件。
//
// 参数：
//   - deps Deps：依赖集合。
//
// 返回值：
//   - http.Handler：已完成路由、CORS 与访问日志包装的处理器；调用方只需挂到监听地址上。
//
// 注意事项：房间管理器自己通过 Sink 推送 WebSocket 消息（docs/server.md），因此 REST
// 处理器只负责「应答本次请求」，不通知任何客户端。
func New(deps Deps) http.Handler {
	h := &handler{
		cfg:      deps.Config,
		sessions: deps.Sessions,
		rooms:    deps.Rooms,
		log:      deps.Logger,
		now:      deps.Now,
	}
	if h.log == nil {
		h.log = zap.NewNop()
	}
	if h.now == nil {
		h.now = time.Now
	}

	mux := http.NewServeMux()
	seen := make(map[string]bool, 12)
	// route 注册一条带方法的业务路由，并为同一路径补一条「方法不允许」兜底。
	// 注意事项：Go 1.22+ 的 mux 中 "GET /x" 比 "/x" 更具体，两者不冲突（docs/server.md）。
	route := func(method, path string, next http.Handler) {
		mux.Handle(method+" "+path, next)
		if !seen[path] {
			seen[path] = true
			mux.HandleFunc(path, h.methodNotAllowed)
		}
	}

	route(http.MethodGet, "/healthz", http.HandlerFunc(h.health))
	route(http.MethodGet, "/api/v1/version", http.HandlerFunc(h.version))
	route(http.MethodPost, "/api/v1/sessions", http.HandlerFunc(h.createSession))
	route(http.MethodGet, "/api/v1/rooms", h.protect(h.listRooms))
	route(http.MethodPost, "/api/v1/rooms", h.protect(h.createRoom))
	route(http.MethodGet, "/api/v1/rooms/{room_id}", h.protect(h.roomDetail))
	route(http.MethodPost, "/api/v1/rooms/{room_id}/join", h.protect(h.joinRoom))
	route(http.MethodPost, "/api/v1/rooms/{room_id}/leave", h.protect(h.leaveRoom))
	route(http.MethodPost, "/api/v1/rooms/{room_id}/ready", h.protect(h.readyRoom))
	route(http.MethodPost, "/api/v1/rooms/{room_id}/start", h.protect(h.startRoom))
	route(http.MethodPut, "/api/v1/rooms/{room_id}/bots", h.protect(h.setRoomBots))
	route(http.MethodGet, "/api/v1/rooms/{room_id}/state", h.protect(h.roomState))

	ws := deps.WS
	if ws == nil {
		ws = http.HandlerFunc(h.wsUnavailable)
	}
	mux.Handle("/api/v1/ws", ws)

	return h.logRequests(h.cors(mux))
}

// authed 是已鉴权请求的处理器；sess 由 token 解析而来。
type authed func(w http.ResponseWriter, r *http.Request, sess session.Session)

// protect 用 Bearer token 鉴权后再交给 next（docs/server.md）。
//
// 参数：
//   - next authed：鉴权通过后的处理器。
//
// 返回值：
//   - http.Handler：包装后的处理器。
//
// 注意事项：身份只以 token 为准；请求体、查询串里的 player_id 不参与判定，
// 也不改动 token 的原文记录（日志只记 player_id）。
func (h *handler) protect(next authed) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := h.ready(); err != nil {
			h.writeError(w, err)
			return
		}
		token, ok := bearerToken(r)
		if !ok {
			h.writeError(w, unauthorizedError())
			return
		}
		found, ok := h.sessions.Get(token)
		if !ok {
			h.writeError(w, unauthorizedError())
			return
		}
		next(w, r, found)
	})
}

// cors 处理跨域请求：白名单跨域写 CORS 头，预检请求单独应答，未列入白名单的来源
// 在写操作上直接 403（docs/server.md）。
//
// 参数：
//   - next http.Handler：业务处理器。
//
// 返回值：
//   - http.Handler：包装后的处理器。
//
// 注意事项：同一响应只写一次 CORS 头；同源与无 Origin 的请求不写 CORS 头。
func (h *handler) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin, cross := crossOrigin(r)
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}
		allowed := h.cfg.OriginAllowed(origin, r.Host)
		if r.Method == http.MethodOptions {
			// 带 Origin 的 OPTIONS 一律按预检处理（浏览器预检不带 Authorization）。
			if !allowed {
				h.writeError(w, api.NewError(api.CodeForbidden, "来源不在白名单内"))
				return
			}
			if cross {
				setCORS(w, origin)
			}
			header := w.Header()
			header.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			header.Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !allowed {
			if isStateChanging(r.Method) {
				h.writeError(w, api.NewError(api.CodeForbidden, "来源不在白名单内"))
				return
			}
			// 读请求照常服务但不写 CORS 头：浏览器端会被 CORS 拦下，服务端不额外拒绝。
			next.ServeHTTP(w, r)
			return
		}
		if cross {
			setCORS(w, origin)
		}
		next.ServeHTTP(w, r)
	})
}

// logRequests 记录访问日志（debug 级别）。
//
// 参数：
//   - next http.Handler：业务处理器。
//
// 返回值：
//   - http.Handler：包装后的处理器。
//
// 注意事项：只记录方法、路径、状态码与耗时，绝不记录 Authorization 或 token
// （docs/server.md）；包装器实现 Unwrap 以便 WebSocket 处理器仍能 Hijack 连接。
func (h *handler) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := h.now()
		rec := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		h.log.Debug("http request",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Int("status", rec.status),
			zap.Duration("latency", h.now().Sub(started)),
		)
	})
}

// statusWriter 记录响应状态码，供访问日志使用。
type statusWriter struct {
	http.ResponseWriter
	status int
}

// Unwrap 暴露被包装的 ResponseWriter，供 http.ResponseController 与
// coder/websocket 找到 Hijacker。
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader 记录首个状态码后透传。
func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

// Write 记录隐式的 200 状态后透传。
func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// health 是存活探针（docs/server.md：响应不含信封，且无需鉴权）。
func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	h.writeJSON(w, http.StatusOK, healthPayload{Status: "ok"})
}

// healthPayload 是存活探针的响应体。
type healthPayload struct {
	Status string `json:"status"`
}

// version 返回版本信息（docs/server.md：无需鉴权）。
func (h *handler) version(w http.ResponseWriter, r *http.Request) {
	h.writeData(w, api.Version{
		Server:           ServerVersion,
		FrontendProtocol: api.FrontendProtocol,
		CoreProtocol:     api.CoreProtocol,
	})
}

// createSession 创建游客会话（docs/server.md：无需鉴权）。
func (h *handler) createSession(w http.ResponseWriter, r *http.Request) {
	if h.sessions == nil {
		h.writeError(w, api.NewError(api.CodeInternal, "服务器依赖未就绪"))
		return
	}
	var body struct {
		Name string `json:"name"`
	}
	present, badErr := h.decodeJSON(w, r, &body)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	if !present {
		h.writeError(w, api.NewError(api.CodeBadMessage, "请求体不能为空"))
		return
	}
	created, err := h.sessions.Create(body.Name)
	if err != nil {
		h.writeError(w, api.NewError(api.CodeBadMessage, "玩家名必须是 1～24 个字符"))
		return
	}
	// 日志只记 player_id，token 不落盘（docs/server.md）。
	h.log.Debug("session created", zap.String("player_id", created.PlayerID))
	h.writeData(w, api.Session{
		PlayerID:  created.PlayerID,
		Token:     created.Token,
		Name:      created.Name,
		ExpiresAt: nil,
	})
}

// listRooms 返回房间列表（docs/server.md：需鉴权）。
func (h *handler) listRooms(w http.ResponseWriter, r *http.Request, sess session.Session) {
	rooms := h.rooms.List()
	if rooms == nil {
		// 空列表序列化为 [] 而不是 null，前端无需额外判空。
		rooms = []*api.Room{}
	}
	h.writeData(w, roomsPayload{Rooms: rooms})
}

// roomsPayload 是 GET /api/v1/rooms 的 data 形状。
type roomsPayload struct {
	Rooms []*api.Room `json:"rooms"`
}

// createRoom 创建房间（docs/server.md：创建者成为房主并加入）。
func (h *handler) createRoom(w http.ResponseWriter, r *http.Request, sess session.Session) {
	var body api.CreateRoomRequest
	present, badErr := h.decodeJSON(w, r, &body)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	if !present {
		h.writeError(w, api.NewError(api.CodeBadMessage, "请求体不能为空"))
		return
	}
	name := strings.TrimSpace(body.Name)
	if count := utf8.RuneCountInString(name); count < 1 || count > roomNameMaxRunes {
		h.writeError(w, api.NewError(api.CodeBadMessage, "房间名必须是 1～32 个字符"))
		return
	}
	players := defaultRoomPlayers
	if body.MaxPlayers != nil {
		players = *body.MaxPlayers
	}
	if players < minRoomPlayers || players > maxRoomPlayers {
		h.writeError(w, api.NewError(api.CodeBadMessage, "max_players 必须在 3～8 之间"))
		return
	}
	isPublic := true
	if body.IsPublic != nil {
		isPublic = *body.IsPublic
	}
	ruleset, badErr := normalizeRuleset(body.Ruleset)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	created, apiErr := h.rooms.Create(sess.PlayerID, name, players, isPublic, ruleset, body.Seed)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.log.Info("room created",
		zap.String("player_id", sess.PlayerID),
		zap.String("room_id", created.RoomID),
	)
	h.writeData(w, created)
}

// normalizeRuleset 校验 ruleset 的形状（docs/server.md：Server 只做字段级校验）。
//
// 参数：
//   - ruleset json.RawMessage：前端原样传来的 ruleset，可为空或 JSON null。
//
// 返回值：
//   - json.RawMessage：去空白后的原样字节；空或 null 时返回 nil（表示未指定，交给 Core 用默认值）。
//   - *api.Error：不是 JSON 对象时返回 BAD_MESSAGE。
//
// 注意事项：字段取值（mode、能力开关……）的合法性由 Core 判定（docs/server.md），本层
// 只保证它是个对象，并原样转发给房间管理器，不做字段增删。
func normalizeRuleset(ruleset json.RawMessage) (json.RawMessage, *api.Error) {
	raw := bytes.TrimSpace(ruleset)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, api.NewError(api.CodeBadMessage, "ruleset 必须是 JSON 对象")
	}
	return raw, nil
}

// roomDetail 返回房间快照（docs/server.md）。
func (h *handler) roomDetail(w http.ResponseWriter, r *http.Request, sess session.Session) {
	snapshot, apiErr := h.rooms.Snapshot(r.PathValue("room_id"))
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, snapshot)
}

// joinRoom 加入房间（docs/server.md）。
func (h *handler) joinRoom(w http.ResponseWriter, r *http.Request, sess session.Session) {
	if badErr := h.decodeEmptyBody(w, r); badErr != nil {
		h.writeError(w, badErr)
		return
	}
	joined, apiErr := h.rooms.Join(r.PathValue("room_id"), sess.PlayerID)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, joined)
}

// leaveRoom 离开房间（docs/server.md）。
func (h *handler) leaveRoom(w http.ResponseWriter, r *http.Request, sess session.Session) {
	if badErr := h.decodeEmptyBody(w, r); badErr != nil {
		h.writeError(w, badErr)
		return
	}
	left, apiErr := h.rooms.Leave(r.PathValue("room_id"), sess.PlayerID)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, left)
}

// startRoom 开始对局（docs/server.md：仅房主；房主判定在房间管理器里，错误码 NOT_HOST）。
// readyRoom 处理 POST /api/v1/rooms/{room_id}/ready（docs/server.md）。
//
// 请求体：{"ready": true}；准备是玩家对自己席位的设置，房主开局要求全员已准备。
func (h *handler) readyRoom(w http.ResponseWriter, r *http.Request, sess session.Session) {
	var payload struct {
		Ready *bool `json:"ready"`
	}
	present, badErr := h.decodeJSON(w, r, &payload)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	if !present || payload.Ready == nil {
		h.writeError(w, api.NewError(api.CodeBadMessage, "缺少 ready 字段"))
		return
	}
	updated, apiErr := h.rooms.Ready(r.PathValue("room_id"), sess.PlayerID, *payload.Ready)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, updated)
}

// setRoomBots 处理 PUT /api/v1/rooms/{room_id}/bots；count 表示房间里的 Bot 总数。
func (h *handler) setRoomBots(w http.ResponseWriter, r *http.Request, sess session.Session) {
	var payload struct {
		Count *int `json:"count"`
	}
	present, badErr := h.decodeJSON(w, r, &payload)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	if !present || payload.Count == nil {
		h.writeError(w, api.NewError(api.CodeBadMessage, "缺少 count 字段"))
		return
	}
	updated, apiErr := h.rooms.SetBots(r.PathValue("room_id"), sess.PlayerID, *payload.Count)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, updated)
}

func (h *handler) startRoom(w http.ResponseWriter, r *http.Request, sess session.Session) {
	if badErr := h.decodeEmptyBody(w, r); badErr != nil {
		h.writeError(w, badErr)
		return
	}
	started, apiErr := h.rooms.Start(r.PathValue("room_id"), sess.PlayerID)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, started)
}

// roomState 返回全量状态与本人可见的增量事件（docs/server.md）。
func (h *handler) roomState(w http.ResponseWriter, r *http.Request, sess session.Session) {
	sinceSeq, badErr := parseSinceSeq(r)
	if badErr != nil {
		h.writeError(w, badErr)
		return
	}
	state, apiErr := h.rooms.State(r.PathValue("room_id"), sess.PlayerID, sinceSeq)
	if apiErr != nil {
		h.writeError(w, apiErr)
		return
	}
	h.writeData(w, state)
}

// parseSinceSeq 解析 since_seq 查询参数（docs/server.md）。
//
// 参数：
//   - r *http.Request：请求。
//
// 返回值：
//   - *int64：没有该参数时为 nil；有则为其取值。
//   - *api.Error：参数存在但不是 int64 时为 BAD_MESSAGE。
//
// 注意事项：nil 表示「只要全量状态」，必须与 0 区分开，因此这里用指针表达存在性。
func parseSinceSeq(r *http.Request) (*int64, *api.Error) {
	values, ok := r.URL.Query()["since_seq"]
	if !ok || len(values) == 0 {
		return nil, nil
	}
	if len(values) > 1 {
		return nil, api.NewError(api.CodeBadMessage, "since_seq 只能出现一次")
	}
	raw := strings.TrimSpace(values[0])
	if raw == "" {
		return nil, api.NewError(api.CodeBadMessage, "since_seq 不能为空")
	}
	seq, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, api.NewError(api.CodeBadMessage, "since_seq 必须是整数")
	}
	return &seq, nil
}

// methodNotAllowed 是已知路径上方法不匹配时的兜底（docs/server.md：错误一律走信封）。
//
// 注意事项：错误体沿用 BAD_MESSAGE，但状态码必须是 405，因此不走 writeError 的映射。
func (h *handler) methodNotAllowed(w http.ResponseWriter, r *http.Request) {
	h.writeJSON(w, http.StatusMethodNotAllowed, api.Envelope{
		OK:    false,
		Error: api.NewError(api.CodeBadMessage, "该路径不支持 "+r.Method+" 方法"),
	})
}

// wsUnavailable 在未注入 WebSocket 处理器时兜底。
func (h *handler) wsUnavailable(w http.ResponseWriter, r *http.Request) {
	h.writeError(w, api.NewError(api.CodeInternal, "实时通道未配置"))
}

// ready 报告运行必需的依赖是否就绪。
//
// 返回值：
//   - *api.Error：缺依赖时返回 INTERNAL，否则 nil。
func (h *handler) ready() *api.Error {
	if h.sessions == nil || h.rooms == nil {
		return api.NewError(api.CodeInternal, "服务器依赖未就绪")
	}
	return nil
}

// decodeJSON 严格解析请求体。
//
// 参数：
//   - w http.ResponseWriter：用于把请求体大小限制写回响应。
//   - r *http.Request：请求。
//   - dst any：目标结构体。
//
// 返回值：
//   - bool：请求体是否存在（空体为 false）。
//   - *api.Error：超限、字段未知或 JSON 语法错误时为 BAD_MESSAGE，否则 nil。
//
// 注意事项：开启 DisallowUnknownFields——多余字段一律报错，避免前端以为传了
// player_id 之类的字段会生效（docs/server.md）；请求体只允许一个 JSON 值。
func (h *handler) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (bool, *api.Error) {
	if r.Body == nil {
		return false, nil
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return false, api.NewError(api.CodeBadMessage, "请求体过大")
		}
		return false, api.NewError(api.CodeBadMessage, "请求体不是合法的 JSON："+err.Error())
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return false, api.NewError(api.CodeBadMessage, "请求体只能包含一个 JSON 对象")
	}
	return true, nil
}

// decodeEmptyBody 校验「没有请求体」的接口（docs/server.md：join / leave / start 无请求体）。
//
// 返回值：
//   - *api.Error：请求体不是空、也不是空对象时为 BAD_MESSAGE，否则 nil。
//
// 注意事项：显式拒绝任何未知字段，避免前端误以为能借请求体覆盖身份（docs/server.md）。
func (h *handler) decodeEmptyBody(w http.ResponseWriter, r *http.Request) *api.Error {
	_, badErr := h.decodeJSON(w, r, &struct{}{})
	return badErr
}

// writeData 写成功响应（docs/server.md）。
func (h *handler) writeData(w http.ResponseWriter, data any) {
	h.writeJSON(w, http.StatusOK, api.Envelope{OK: true, Data: data})
}

// writeError 按错误码对应的 HTTP 状态写失败响应（docs/server.md）。
//
// 注意事项：INTERNAL 的原因只进日志、不返回给前端（docs/server.md「不透传细节」）；
// 其余错误码的 message 原样透传。
func (h *handler) writeError(w http.ResponseWriter, apiErr *api.Error) {
	if apiErr == nil {
		apiErr = api.NewError(api.CodeInternal, "未知错误")
	}
	if apiErr.Code == api.CodeInternal {
		h.log.Error("internal error", zap.String("detail", apiErr.Message))
		apiErr = api.NewError(api.CodeInternal, "服务器内部错误")
	}
	h.writeJSON(w, apiErr.HTTPStatus(), api.Envelope{OK: false, Error: apiErr})
}

// writeJSON 以 UTF-8 JSON 写出响应。
func (h *handler) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		h.log.Debug("write response failed", zap.Error(err))
	}
}

// bearerToken 从 Authorization 头解析 Bearer token。
//
// 参数：
//   - r *http.Request：请求。
//
// 返回值：
//   - string：token 原文。
//   - bool：头缺失、不是 Bearer 或 token 为空时为 false。
//
// 注意事项：scheme 大小写不敏感（RFC 7235）；token 只在本函数与 session.Store 之间
// 流转，绝不写入日志或响应（docs/server.md）。
func bearerToken(r *http.Request) (string, bool) {
	const prefix = "bearer "
	raw := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(raw) <= len(prefix) || !strings.EqualFold(raw[:len(prefix)], prefix) {
		return "", false
	}
	token := strings.TrimSpace(raw[len(prefix):])
	return token, token != ""
}

// unauthorizedError 构造缺 token / token 无效的统一错误。
func unauthorizedError() *api.Error {
	return api.NewError(api.CodeUnauthorized, "缺少或无效的 token")
}

// crossOrigin 判断请求是否来自跨域来源。
//
// 参数：
//   - r *http.Request：请求。
//
// 返回值：
//   - string：Origin 头的值；没有 Origin 时为空串。
//   - bool：是否跨域（同源返回 false）。
//
// 注意事项：同源判定与 config.OriginAllowed 一致（Origin 等于 http/https + Host）；
// 空 Origin（curl、非浏览器）既不同源也不跨域，无需 CORS 头。
func crossOrigin(r *http.Request) (string, bool) {
	origin := strings.TrimRight(strings.TrimSpace(r.Header.Get("Origin")), "/")
	if origin == "" {
		return "", false
	}
	if host := r.Host; host != "" && (origin == "http://"+host || origin == "https://"+host) {
		return origin, false
	}
	return origin, true
}

// isStateChanging 报告某方法是否会改变服务端状态。
func isStateChanging(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}

// setCORS 写出跨域响应头。
//
// 参数：
//   - w http.ResponseWriter：响应。
//   - origin string：已通过白名单校验的来源。
//
// 注意事项：用 Set 覆盖而非追加，保证同一响应不会出现重复的
// Access-Control-Allow-Origin / Vary。
func setCORS(w http.ResponseWriter, origin string) {
	header := w.Header()
	header.Set("Access-Control-Allow-Origin", origin)
	if !slices.Contains(header.Values("Vary"), "Origin") {
		header.Add("Vary", "Origin")
	}
}
