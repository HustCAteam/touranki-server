// Package ws 实现前端的实时通道（docs/server.md）：握手、鉴权、心跳、消息编解码与推送投放。
//
// 注意事项：本包只管「连接层」。房间与对局状态属于 room 包，docs/server.md 的可见性规则由
// 房间管理器按收件人调用 Sink（即 Hub.Deliver）实现——本包不解释 action 的语义、不改
// 变任何游戏状态、也不做「整体广播 Core 响应」。
package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"go.uber.org/zap"

	"touranki-server/internal/api"
	"touranki-server/internal/config"
	"touranki-server/internal/session"
)

// 实时通道的默认参数（docs/server.md）。
const (
	// DefaultAuthTimeout 是握手后完成 auth 的时限。
	DefaultAuthTimeout = 5 * time.Second
	// DefaultHeartbeatTimeout 是「未收到任何客户端消息」的容忍上限，超过即关闭连接。
	DefaultHeartbeatTimeout = 90 * time.Second
	// DefaultWriteTimeout 是单条出站消息的写出时限。
	DefaultWriteTimeout = 10 * time.Second
)

// outboundQueueSize 是单条连接的出站队列长度。
//
// 注意事项：队列有界是硬要求——一个慢客户端不得拖住整个房间（docs/server.md）。
const outboundQueueSize = 64

// maxMessageBytes 是单条客户端消息的大小上限。
//
// 注意事项：超限时由 coder/websocket 直接断开连接（关闭码 1009），以避免读入无界内存；
// 本包自己决定的关闭码只有 4001 / 4002 / 4008（docs/server.md）。
const maxMessageBytes = 1 << 20

// Rooms 是本包消费的房间管理器能力（room.Manager 满足它）。
//
// 注意事项：接口在本包内声明是为了避免包间循环依赖（room 依赖 Sink，Hub 依赖 Rooms），
// 签名必须与 room.Manager 保持一致。协议失败一律以 *api.Error 返回，而不是裸 error。
type Rooms interface {
	// State 返回某玩家可见的房间状态与增量事件（docs/server.md）。
	State(roomID, playerID string, sinceSeq *int64) (*api.RoomState, *api.Error)
	// Action 转发一次对局操作；response / state / events 由房间管理器自己推送（docs/server.md）。
	Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage) *api.Error
	// RoomOf 返回玩家当前所在的房间。
	RoomOf(playerID string) (string, bool)
	// PresenceChanged 通知某玩家的在线状态发生变化，由管理器广播最新的房间快照。
	PresenceChanged(playerID string)
}

// Sink 是房间管理器的推送出口（room.Sink）。
//
// 注意事项：*Hub 实现它；装配时把 Hub 交给房间管理器后，所有面向客户端的推送都经此路径。
type Sink interface {
	// Deliver 把一条消息投递给某玩家；收件人离线时为静默 no-op。
	Deliver(playerID string, msg api.ServerMessage)
}

// Deps 是构造 Hub 所需的依赖。
//
// 注意事项：时间与超时都可注入，便于测试；零值超时会回落到上面的默认值。
type Deps struct {
	// Config 提供 WebSocket 握手的来源白名单（docs/server.md）。
	Config config.Config
	// Sessions 是游客会话表，token 即身份（docs/server.md）。
	Sessions *session.Store
	// Rooms 是房间管理器；为 nil 时所有连接都按「不在房间内」处理。
	Rooms Rooms
	// Logger 是日志器；为 nil 时使用静默日志器。
	Logger *zap.Logger
	// Now 返回当前时间；为 nil 时使用 time.Now。
	Now func() time.Time
	// AuthTimeout 是握手后完成 auth 的时限，默认 DefaultAuthTimeout。
	AuthTimeout time.Duration
	// HeartbeatTimeout 是心跳超时，默认 DefaultHeartbeatTimeout。
	HeartbeatTimeout time.Duration
	// WriteTimeout 是单条消息的写出时限，默认 DefaultWriteTimeout。
	WriteTimeout time.Duration
}

// Hub 是实时通道的入口：一条 WebSocket 连接一条 conn，玩家 id 是投递地址。
//
// 注意事项：Hub 自身只有 conns 一处可变状态，且只由 mu 保护；连接内的出站写入由各自的
// 写协程独占，因此不存在对同一连接的并发写。
type Hub struct {
	cfg              config.Config
	sessions         *session.Store
	rooms            Rooms
	logger           *zap.Logger
	now              func() time.Time
	authTimeout      time.Duration
	heartbeatTimeout time.Duration
	writeTimeout     time.Duration
	originPatterns   []string

	mu      sync.Mutex
	conns   map[string]*conn
	stopped bool

	stopOnce sync.Once
}

var _ Sink = (*Hub)(nil)

// NewHub 构造 Hub。
//
// 参数：
//   - deps Deps：依赖与可注入的超时。
//
// 返回值：
//   - *Hub：可直接注册到 /api/v1/ws 的处理器，同时是房间管理器的 Sink。
func NewHub(deps Deps) *Hub {
	h := &Hub{
		cfg:              deps.Config,
		sessions:         deps.Sessions,
		rooms:            deps.Rooms,
		logger:           deps.Logger,
		now:              deps.Now,
		authTimeout:      deps.AuthTimeout,
		heartbeatTimeout: deps.HeartbeatTimeout,
		writeTimeout:     deps.WriteTimeout,
		originPatterns:   originPatterns(deps.Config.AllowedOrigins),
		conns:            make(map[string]*conn),
	}
	if h.logger == nil {
		h.logger = zap.NewNop()
	}
	if h.now == nil {
		h.now = time.Now
	}
	if h.authTimeout <= 0 {
		h.authTimeout = DefaultAuthTimeout
	}
	if h.heartbeatTimeout <= 0 {
		h.heartbeatTimeout = DefaultHeartbeatTimeout
	}
	if h.writeTimeout <= 0 {
		h.writeTimeout = DefaultWriteTimeout
	}
	return h
}

// ServeHTTP 处理 /api/v1/ws 的握手与整条连接的生命周期（docs/server.md）。
//
// 参数：
//   - w http.ResponseWriter：握手响应；升级成功后由 WebSocket 独占。
//   - r *http.Request：握手请求，只读取 Origin / Host。
//
// 注意事项：来源不在白名单时在升级前拒绝（403）；鉴权失败 / 超时以 4001 关闭。浏览器
// 的 WebSocket API 无法自定义请求头，因此 token 不走 Authorization（docs/server.md）。
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 本包挂在 /api/v1/ws 上（不按方法注册），因此非 GET 一律拒绝。
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	if h.isStopped() {
		h.writeUnavailable(w)
		return
	}
	if !h.cfg.OriginAllowed(r.Header.Get("Origin"), r.Host) {
		h.writeForbidden(w)
		return
	}

	// 库自身的 Origin 校验要求把白名单改成「主机（可含 scheme）」模式；本包已在上一步
	// 用 config.OriginAllowed 做权威判断，这里只是让库不要重复拒绝合法的跨源来源。
	wsConn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: h.originPatterns})
	if err != nil {
		h.logger.Debug("WebSocket 握手失败", zap.Error(err))
		return
	}
	wsConn.SetReadLimit(maxMessageBytes)

	sess, ok := h.authenticate(wsConn)
	if !ok {
		return
	}
	h.newConn(wsConn, sess).serve()
}

// Deliver 把一条消息投递给某玩家的实时连接（房间管理器的 Sink）。
//
// 参数：
//   - playerID string：收件人；离线或未知玩家为静默 no-op。
//   - msg api.ServerMessage：要投放的消息。
//
// 注意事项：本方法绝不阻塞房间——出站队列满时丢弃那条连接（记一条 warn 日志并以 4002
// 关闭），而不是等待慢客户端。
func (h *Hub) Deliver(playerID string, msg api.ServerMessage) {
	h.mu.Lock()
	target := h.conns[playerID]
	h.mu.Unlock()
	if target == nil {
		return
	}
	target.send(msg)
}

// authenticate 读取握手后的首条消息完成鉴权（docs/server.md）。
//
// 参数：
//   - wsConn *websocket.Conn：已升级、尚未鉴权的连接。
//
// 返回值：
//   - session.Session：命中的会话。
//   - bool：鉴权失败时为 false，此时连接已用 4001 关闭。
//
// 注意事项：鉴权前不接受任何其它消息类型；超时用看门狗实现而不是带 deadline 的
// Read——库在 ctx 到期时会直接断开底层连接，客户端只会看到 1006 而不是 4001。
func (h *Hub) authenticate(wsConn *websocket.Conn) (session.Session, bool) {
	unauthorized := func(reason string) (session.Session, bool) {
		_ = wsConn.Close(websocket.StatusCode(api.CloseUnauthorized), reason)
		return session.Session{}, false
	}
	if h.sessions == nil {
		return unauthorized("会话服务不可用")
	}

	// decided 仲裁「鉴权成功」与「鉴权超时」：先到者胜，后到者不再改动连接。
	var decided atomic.Bool
	watchdog := time.AfterFunc(h.authTimeout, func() {
		if !decided.CompareAndSwap(false, true) {
			return
		}
		h.logger.Debug("鉴权超时，关闭连接")
		_ = wsConn.Close(websocket.StatusCode(api.CloseUnauthorized), "鉴权超时")
	})
	defer watchdog.Stop()

	typ, data, err := wsConn.Read(context.Background())
	if err != nil {
		h.logger.Debug("鉴权前连接中断", zap.Error(err))
		return unauthorized("鉴权超时或连接中断")
	}
	var msg api.ClientMessage
	if typ != websocket.MessageText || json.Unmarshal(data, &msg) != nil || msg.Type != api.MsgAuth {
		h.logger.Debug("首条消息不是合法的 auth")
		return unauthorized("首条消息必须是 auth")
	}
	sess, found := h.sessions.Get(msg.Token)
	if !found {
		// 只记事件，不记 token 本身（docs/server.md）。
		h.logger.Debug("令牌无效")
		return unauthorized("令牌无效")
	}
	if !decided.CompareAndSwap(false, true) {
		// 看门狗已经赢下仲裁并正在关闭连接，这条迟到的 auth 不再被接受。
		return session.Session{}, false
	}
	return sess, true
}

// writeForbidden 在升级前拒绝来源不合法的握手（docs/server.md 的 HTTP 错误信封）。
func (h *Hub) writeForbidden(w http.ResponseWriter) {
	body, err := json.Marshal(api.Envelope{OK: false, Error: api.NewError(api.CodeForbidden, "来源不被允许")})
	if err != nil {
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write(body)
}

// Shutdown 优雅停机：停止接纳新连接，并以 1001（going away）关闭全部现存连接。
//
// 参数：
//   - ctx context.Context：等待各连接收尾（读协程与写协程退出）的时限。
//
// 返回值：
//   - error：ctx 先到期时返回 ctx.Err()，否则 nil。
//
// 注意事项：
//   - 幂等：重复调用只会继续等待尚未收尾的连接，不会重复关闭；
//   - 返回 nil 时，本包为每条连接起的读协程与写协程都已退出（不存在写协程泄漏）；
//   - 关闭帧发出后由库自己完成关闭握手，握手协程最长再活 5s（库把该超时写死），
//     ctx 到期即返回，不再等它。
func (h *Hub) Shutdown(ctx context.Context) error {
	h.stopOnce.Do(func() {
		h.mu.Lock()
		h.stopped = true
		conns := make([]*conn, 0, len(h.conns))
		for _, c := range h.conns {
			conns = append(conns, c)
		}
		h.mu.Unlock()

		h.logger.Info("实时通道开始停机", zap.Int("conns", len(conns)))
		for _, c := range conns {
			c.terminate(int(websocket.StatusGoingAway), "服务正在停机")
		}
	})

	for _, c := range h.snapshotConns() {
		select {
		case <-c.finished:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// snapshotConns 返回当前登记的所有连接。
func (h *Hub) snapshotConns() []*conn {
	h.mu.Lock()
	defer h.mu.Unlock()
	conns := make([]*conn, 0, len(h.conns))
	for _, c := range h.conns {
		conns = append(conns, c)
	}
	return conns
}

// isStopped 报告是否已进入停机状态。
func (h *Hub) isStopped() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.stopped
}

// writeUnavailable 拒绝停机期间到来的握手。
//
// 注意事项：docs/server.md 没有「服务不可用」专用错误码，这里用 INTERNAL 的错误码配上
// 503 状态码（停机属于服务端状态，不是客户端消息不合法）。
func (h *Hub) writeUnavailable(w http.ResponseWriter) {
	body, err := json.Marshal(api.Envelope{OK: false, Error: api.NewError(api.CodeInternal, "服务正在停机")})
	if err != nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write(body)
}

// originPatterns 把配置里的来源白名单转成库要求的「主机」模式（去掉 scheme）。
func originPatterns(allowed []string) []string {
	patterns := make([]string, 0, len(allowed))
	for _, origin := range allowed {
		trimmed := strings.TrimSpace(origin)
		if i := strings.Index(trimmed, "://"); i >= 0 {
			trimmed = trimmed[i+3:]
		}
		if trimmed = strings.TrimRight(trimmed, "/"); trimmed != "" {
			patterns = append(patterns, trimmed)
		}
	}
	return patterns
}

// conn 是一条已鉴权的实时连接。
//
// 注意事项：所有出站帧（数据消息、ping、关闭帧）都只由 writeLoop 一条协程写出，因此
// 不会出现消息交错；closeCode / closeReason 只在 closeOnce 内写入，读者必须先观察到
// done 已关闭，故无需额外加锁。
type conn struct {
	hub      *Hub
	wsConn   *websocket.Conn
	playerID string
	name     string
	ctx      context.Context
	cancel   context.CancelFunc

	out      chan []byte
	pings    chan struct{}
	done     chan struct{}
	lastSeen atomic.Int64

	closeOnce   sync.Once
	closeCode   atomic.Int32
	closeReason string

	heartbeatDone chan struct{}
	writerDone    chan struct{}
	finished      chan struct{}
}

// newConn 包装一条已鉴权的连接。
func (h *Hub) newConn(wsConn *websocket.Conn, sess session.Session) *conn {
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{
		hub:           h,
		wsConn:        wsConn,
		playerID:      sess.PlayerID,
		name:          sess.Name,
		ctx:           ctx,
		cancel:        cancel,
		out:           make(chan []byte, outboundQueueSize),
		pings:         make(chan struct{}, 1),
		done:          make(chan struct{}),
		heartbeatDone: make(chan struct{}),
		writerDone:    make(chan struct{}),
		finished:      make(chan struct{}),
	}
	c.lastSeen.Store(h.now().UnixNano())
	return c
}

// serve 运行一条已鉴权连接到其结束（由 ServeHTTP 在同一协程内调用）。
//
// 注意事项：read 循环是连接的所有者——它负责收尾（注销、清除在线状态、等写协程退出）；
// 关闭帧由写协程发出，因此协议错误也能带着 4002 / 4008 这样的关闭码抵达客户端。
func (c *conn) serve() {
	go c.writeLoop()
	go c.heartbeatLoop()
	defer func() {
		c.cancel()
		c.terminate(0, "")
		<-c.heartbeatDone
		c.hub.unregister(c)
		// 写协程只把关闭帧交给库（见 writeLoop），因此一定先于本函数返回。
		<-c.writerDone
		close(c.finished)
	}()

	if !c.hub.register(c) {
		return
	}

	// docs/server.md：鉴权成功后先发 welcome。
	now := c.hub.now().UTC().Truncate(time.Second)
	c.send(api.ServerMessage{
		Type:             api.MsgWelcome,
		PlayerID:         c.playerID,
		Name:             c.name,
		FrontendProtocol: api.FrontendProtocol,
		ServerTime:       &now,
	})

	// docs/server.md：已在房间内的玩家自动订阅该房间——先让房间管理器广播最新快照
	// （本次连接的 online 已为 true），再单独补发一份自己的 state。
	if roomID, ok := c.hub.roomOf(c.playerID); ok {
		c.hub.rooms.PresenceChanged(c.playerID)
		c.hub.sendState(c, roomID, nil)
	}

	for {
		typ, data, err := c.wsConn.Read(context.Background())
		if err != nil {
			return
		}
		c.touch()
		if typ != websocket.MessageText {
			c.hub.logger.Debug("收到非文本消息", zap.String("player_id", c.playerID))
			c.terminate(api.CloseBadMessage, "只接受 JSON 文本消息")
			return
		}
		if !c.hub.handleMessage(c, data) {
			return
		}
	}
}

// register 把连接登记为玩家的当前连接，并顶掉旧连接（docs/server.md）。
//
// 返回值：
//   - bool：false 表示服务正在停机，连接已被要求以 1001 关闭。
//
// 注意事项：必须先写入 conns 再顶掉旧连接，旧连接的收尾才会看到「自己已不是当前连接」
// 而不把玩家置为离线。
func (h *Hub) register(c *conn) bool {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		c.terminate(int(websocket.StatusGoingAway), "服务正在停机")
		return false
	}
	previous := h.conns[c.playerID]
	h.conns[c.playerID] = c
	h.mu.Unlock()

	h.setOnline(c.playerID, true)
	if previous != nil {
		h.logger.Info("新连接顶掉同一玩家的旧连接", zap.String("player_id", c.playerID))
		previous.terminate(api.CloseBadMessage, "该玩家已在新的连接上登录")
	}
	return true
}

// unregister 注销连接。
//
// 注意事项：只有它仍是该玩家的当前连接时才清除在线状态并通知房间管理器，否则「新连接
// 顶掉旧连接」时旧连接的收尾会把仍然在线的玩家标成离线。
func (h *Hub) unregister(c *conn) {
	h.mu.Lock()
	current, ok := h.conns[c.playerID]
	if ok && current == c {
		delete(h.conns, c.playerID)
	}
	h.mu.Unlock()
	if ok && current != c {
		return
	}
	h.setOnline(c.playerID, false)
	if h.rooms != nil {
		h.rooms.PresenceChanged(c.playerID)
	}
}

// setOnline 更新会话表的在线状态。
func (h *Hub) setOnline(playerID string, online bool) {
	if h.sessions == nil {
		return
	}
	h.sessions.SetOnline(playerID, online)
}

// roomOf 返回玩家所在房间，未接入房间管理器时一律视为不在房间内。
func (h *Hub) roomOf(playerID string) (string, bool) {
	if h.rooms == nil {
		return "", false
	}
	return h.rooms.RoomOf(playerID)
}

// handleMessage 处理一条已鉴权的客户端消息。
//
// 返回值：
//   - bool：false 表示连接应当关闭（已按 docs/server.md 设置关闭码）。
func (h *Hub) handleMessage(c *conn, data []byte) bool {
	var msg api.ClientMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		h.logger.Debug("消息不是合法 JSON", zap.String("player_id", c.playerID), zap.Error(err))
		c.terminate(api.CloseBadMessage, "消息不是合法的 JSON")
		return false
	}
	// 日志只带 player_id 与消息类型，绝不含 token（docs/server.md）。
	h.logger.Debug("收到客户端消息", zap.String("player_id", c.playerID), zap.String("msg_type", msg.Type))

	switch msg.Type {
	case api.MsgAction:
		h.handleAction(c, msg)
	case api.MsgSync:
		h.handleSync(c, msg)
	case api.MsgPing:
		// docs/server.md：pong 原样回显 ts。
		c.send(api.ServerMessage{Type: api.MsgPong, TS: msg.TS})
	default:
		h.logger.Debug("未知的消息类型", zap.String("player_id", c.playerID), zap.String("msg_type", msg.Type))
		c.terminate(api.CloseBadMessage, "未知的消息类型")
		return false
	}
	return true
}

// handleAction 把一次对局操作转交给房间管理器（docs/server.md）。
//
// 注意事项：response / state / events 都由房间管理器按可见性经 Sink 推送，本函数不再
// 补发 response（否则客户端会收到两条应答）。只有「不在房间内」这种管理器无法应答的
// 情况才由 Hub 直接回 error。
func (h *Hub) handleAction(c *conn, msg api.ClientMessage) {
	roomID, ok := h.roomOf(c.playerID)
	if !ok {
		c.send(errorMessage(api.CodeNotInRoom, "尚未加入任何房间", msg.RequestID))
		return
	}
	if err := h.rooms.Action(c.ctx, roomID, c.playerID, msg.RequestID, msg.Action); err != nil {
		h.logger.Debug("房间管理器拒绝了操作", zap.String("player_id", c.playerID), zap.String("code", err.Code))
	}
}

// handleSync 处理断线补齐（docs/server.md）：state 与遗漏的 events 只发给请求者。
func (h *Hub) handleSync(c *conn, msg api.ClientMessage) {
	roomID, ok := h.roomOf(c.playerID)
	if !ok {
		c.send(errorMessage(api.CodeNotInRoom, "尚未加入任何房间", ""))
		return
	}
	h.sendState(c, roomID, msg.SinceSeq)
}

// sendState 向单条连接补发一份房间状态（docs/server.md）。
//
// 参数：
//   - c *conn：收件连接，只发给它自己（docs/server.md）。
//   - roomID string：房间 id。
//   - sinceSeq *int64：增量起点；为 nil 时只补全量状态、不发 events。
func (h *Hub) sendState(c *conn, roomID string, sinceSeq *int64) {
	state, apiErr := h.rooms.State(roomID, c.playerID, sinceSeq)
	if apiErr != nil {
		c.send(errorMessage(apiErr.Code, apiErr.Message, ""))
		return
	}
	if state == nil {
		h.logger.Error("房间管理器没有返回状态", zap.String("player_id", c.playerID))
		c.send(errorMessage(api.CodeInternal, "服务内部错误", ""))
		return
	}
	seq := state.Seq
	c.send(api.ServerMessage{
		Type:         api.MsgState,
		Seq:          &seq,
		State:        state.State,
		Private:      state.Private,
		Pending:      state.Pending,
		LegalActions: state.LegalActions,
		WaitingFor:   state.WaitingFor,
	})
	if sinceSeq != nil && hasJSON(state.Events) {
		c.send(api.ServerMessage{Type: api.MsgEvents, Seq: &seq, Events: state.Events})
	}
}

// touch 刷新心跳计时。
func (c *conn) touch() { c.lastSeen.Store(c.hub.now().UnixNano()) }

// send 序列化并投递一条消息。
//
// 返回值：
//   - bool：false 表示消息没能进入队列（已关闭或队列已满）。
func (c *conn) send(msg api.ServerMessage) bool {
	payload, err := json.Marshal(msg)
	if err != nil {
		// ServerMessage 全部由本包构造，正常不会失败；不 panic，只丢弃这一条。
		c.hub.logger.Error("消息序列化失败", zap.String("player_id", c.playerID), zap.String("msg_type", msg.Type), zap.Error(err))
		return false
	}
	return c.enqueue(payload)
}

// enqueue 把已序列化的消息放入出站队列；队列满即丢弃该连接（4002）。
func (c *conn) enqueue(payload []byte) bool {
	select {
	case c.out <- payload:
		return true
	default:
		c.hub.logger.Warn("出站队列已满，关闭该连接", zap.String("player_id", c.playerID))
		c.terminate(api.CloseBadMessage, "客户端消费消息过慢")
		return false
	}
}

// writeLoop 是这条连接唯一的出站写协程。
//
// 注意事项：done 关闭后把关闭帧交给库就收工——本包关掉的是「写出」这一侧，而库的关闭
// 握手（等对端关闭帧）最长可能等 5 秒，不该拖住连接的收尾；未设置关闭码时直接断开即可。
func (c *conn) writeLoop() {
	defer close(c.writerDone)
	for {
		select {
		case payload := <-c.out:
			if err := c.write(payload); err != nil {
				c.abort(err)
				return
			}
		case <-c.pings:
			ctx, cancel := context.WithTimeout(context.Background(), c.hub.writeTimeout)
			err := c.wsConn.Ping(ctx)
			cancel()
			if err != nil {
				c.abort(err)
				return
			}
		case <-c.done:
			if c.closeCode.Load() == 0 {
				_ = c.wsConn.CloseNow()
				return
			}
			go c.closeTransport()
			return
		}
	}
}

// write 写出一条文本消息。
func (c *conn) write(payload []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.hub.writeTimeout)
	defer cancel()
	return c.wsConn.Write(ctx, websocket.MessageText, payload)
}

// abort 在写出失败后收尾。
func (c *conn) abort(err error) {
	c.hub.logger.Debug("出站帧写出失败", zap.String("player_id", c.playerID), zap.Error(err))
	c.terminate(0, "")
	c.closeTransport()
}

// closeTransport 收尾占用的连接：有关闭码时做一次关闭握手（关闭帧就是这一步写出的），
// 否则直接断开。
func (c *conn) closeTransport() {
	if code := int(c.closeCode.Load()); code != 0 {
		_ = c.wsConn.Close(websocket.StatusCode(code), c.closeReason)
		return
	}
	_ = c.wsConn.CloseNow()
}

// heartbeatLoop 负责心跳：空闲时主动发 WS ping，超过时限未收到任何消息则关闭连接。
//
// 注意事项：ping 只是给中间设备（如 nginx 的 60s 空闲超时）看的，不刷新心跳计时——
// 否则一个只会回 pong 的客户端永远不会超时（docs/server.md）。
func (c *conn) heartbeatLoop() {
	defer close(c.heartbeatDone)

	interval := c.hub.heartbeatTimeout / 2
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			idle := c.hub.now().Sub(time.Unix(0, c.lastSeen.Load()))
			if idle >= c.hub.heartbeatTimeout {
				c.hub.logger.Debug("心跳超时，关闭连接", zap.String("player_id", c.playerID))
				c.terminate(api.CloseHeartbeatMiss, "心跳超时")
				return
			}
			if idle >= interval {
				select {
				case c.pings <- struct{}{}:
				default:
					// 上一轮的 ping 还没写出去，跳过本轮。
				}
			}
		}
	}
}

// terminate 请求关闭连接：记录关闭码并唤醒写协程与心跳协程，重复调用只有第一次生效。
func (c *conn) terminate(code int, reason string) {
	c.closeOnce.Do(func() {
		c.closeCode.Store(int32(code))
		c.closeReason = reason
		close(c.done)
	})
}

// errorMessage 构造一条连接级错误消息（docs/server.md）。
func errorMessage(code, message, requestID string) api.ServerMessage {
	return api.ServerMessage{Type: api.MsgError, Error: api.NewError(code, message), RequestID: requestID}
}

// hasJSON 判断一段透传的 JSON 是否真的有内容（缺省与 null 都算没有）。
func hasJSON(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed != "" && trimmed != "null"
}
