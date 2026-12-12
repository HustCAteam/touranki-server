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
// 本包自定义的关闭码见 docs/server.md。
const maxMessageBytes = 1 << 20

// Rooms 是本包消费的房间管理器能力（room.Manager 满足它）。
//
// 注意事项：接口在本包内声明是为了避免包间循环依赖（room 依赖 Sink，Hub 依赖 Rooms），
// 签名必须与 room.Manager 保持一致。协议失败一律以 *api.Error 返回，而不是裸 error。
type Rooms interface {
	// Sync 在同一次房间加锁期间向原连接依次投递 state 和非空增量 events。
	Sync(ctx context.Context, roomID, playerID string, sinceSeq *int64, reply func(api.ServerMessage) bool) *api.Error
	// Action 先经 reply 回应原连接，再分发状态。未能路由的错误交由 Hub 回应。
	Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage, reply func(api.ServerMessage) bool) *api.Error
	// Chat 校验当前房间并处理发言或历史补齐，回执与历史仅走原连接。
	Chat(ctx context.Context, playerID string, msg api.ClientMessage, reply func(api.ServerMessage) bool) *api.Error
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
	// Expire 通知当前连接房间已过期，不撤销会话。
	Expire(playerID string)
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
// mu 保护连接登记和在线标记的变更，不得持它调用房间管理器（房间锁内也会调用 Sink）。
type Hub struct {
	cfg              config.Config
	sessions         *session.Store
	rooms            Rooms
	logger           *zap.Logger
	now              func() time.Time
	authTimeout      time.Duration
	heartbeatTimeout time.Duration
	writeTimeout     time.Duration

	mu      sync.Mutex
	conns   map[string]*conn   // 当前可投递的连接
	active  map[*conn]struct{} // 从准许升级到所有协程退出，包括鉴权中、被替换的连接
	stopped bool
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
		conns:            make(map[string]*conn),
		active:           make(map[*conn]struct{}),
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
//   - r *http.Request：握手请求，来源判断与 REST 共用配置。
//
// 注意事项：来源不在白名单时在升级前拒绝（403）；鉴权失败 / 超时以 4001 关闭。浏览器
// 的 WebSocket API 无法自定义请求头，因此 token 不走 Authorization（docs/server.md）。
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 本包挂在 /api/v1/ws 上（不按方法注册），因此非 GET 一律拒绝。
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		reject(w, http.StatusMethodNotAllowed, api.CodeBadMessage, "只接受 GET 请求")
		return
	}
	if _, _, allowed := h.cfg.CheckOrigin(r); !allowed {
		reject(w, http.StatusForbidden, api.CodeForbidden, "来源不被允许")
		return
	}

	// 在可能脱离 HTTP 服务管理的 Hijack 之前登记，避免停机漏掉正在升级的连接。
	c := h.admit()
	if c == nil {
		reject(w, http.StatusServiceUnavailable, api.CodeInternal, "服务正在停机")
		return
	}
	defer h.release(c)

	// CheckOrigin 已校验实际协议、主机和端口；不能再由库按主机通配模式重判。
	wsConn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		h.logger.Debug("WebSocket 握手失败", zap.Error(err))
		return
	}
	wsConn.SetReadLimit(maxMessageBytes)
	c.serve(wsConn)
}

func reject(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(api.Envelope{OK: false, Error: api.NewError(code, message)})
}

func (h *Hub) admit() *conn {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{hub: h, ctx: ctx, cancel: cancel, finished: make(chan struct{})}
	h.active[c] = struct{}{}
	return c
}

func (h *Hub) release(c *conn) {
	c.terminate(0, "")
	h.mu.Lock()
	delete(h.active, c)
	close(c.finished)
	h.mu.Unlock()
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

// Expire 只请求关闭此刻登记的连接，不等待关闭握手，也不影响后续重连。
func (h *Hub) Expire(playerID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.conns[playerID]; c != nil {
		c.terminate(api.CloseRoomExpired, "ROOM_EXPIRED")
	}
}

// authenticate 读取首条消息完成鉴权。超时交给写协程送出 4001；直接给 Read 设置
// deadline 会断开底层连接，使客户端只看到 1006。
func (c *conn) authenticate() (session.Session, bool) {
	h := c.hub
	unauthorized := func(reason string) (session.Session, bool) {
		c.terminate(api.CloseUnauthorized, reason)
		return session.Session{}, false
	}
	if h.sessions == nil {
		return unauthorized("会话服务不可用")
	}

	watchdog := time.AfterFunc(h.authTimeout, func() {
		c.terminate(api.CloseUnauthorized, "鉴权超时")
	})
	defer watchdog.Stop()

	typ, data, err := c.wsConn.Read(context.Background())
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
	if !watchdog.Stop() {
		return unauthorized("鉴权超时")
	}
	return sess, true
}

// Shutdown 停止接纳新连接，并让所有已准入的连接以 1001 关闭。等待包含关闭握手；
// 即使本次 ctx 到期，后一次 Shutdown 也会继续等待尚未退出的读写协程。
func (h *Hub) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	h.stopped = true
	pending := make([]<-chan struct{}, 0, len(h.active))
	for c := range h.active {
		c.terminate(int(websocket.StatusGoingAway), "服务正在停机")
		pending = append(pending, c.finished)
	}
	h.mu.Unlock()

	for _, finished := range pending {
		select {
		case <-finished:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// conn 对应一次握手。ctx 在替换、过期或停机时同步失效；底层连接由写协程独占关闭，
// 不把此 ctx 传给 Read，以免取消时丢失关闭码。
type conn struct {
	hub      *Hub
	wsConn   *websocket.Conn
	playerID string
	ctx      context.Context
	cancel   context.CancelFunc

	out      chan []byte
	pings    chan struct{}
	lastSeen atomic.Int64

	closeOnce   sync.Once
	closeCode   int
	closeReason string
	finished    chan struct{}
}

func (c *conn) serve(wsConn *websocket.Conn) {
	c.wsConn = wsConn
	c.out = make(chan []byte, outboundQueueSize)
	c.pings = make(chan struct{}, 1)

	var workers sync.WaitGroup
	workers.Go(c.writeLoop)
	defer func() {
		c.terminate(0, "")
		if c.playerID != "" {
			c.hub.unregister(c)
		}
		workers.Wait()
	}()

	sess, ok := c.authenticate()
	if !ok {
		return
	}
	c.playerID = sess.PlayerID
	if !c.hub.register(c, sess.Name) {
		return
	}
	c.touch()
	workers.Go(c.heartbeatLoop)

	// 已在房间内的玩家自动订阅：更新在线快照，再补本人状态。
	if roomID, ok := c.hub.roomOf(c.playerID); ok && c.ctx.Err() == nil {
		c.hub.rooms.PresenceChanged(c.playerID)
		c.replyError("", c.hub.rooms.Sync(c.ctx, roomID, c.playerID, nil, c.send))
	}

	for c.ctx.Err() == nil {
		typ, data, err := c.wsConn.Read(context.Background())
		if err != nil || c.ctx.Err() != nil {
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

// register 的锁内顺序保证旧请求先失效，新连接在收到任何广播前已排好 welcome。
func (h *Hub) register(c *conn, name string) bool {
	now := h.now().UTC().Truncate(time.Second)
	h.mu.Lock()
	if c.ctx.Err() != nil {
		h.mu.Unlock()
		return false
	}
	previous := h.conns[c.playerID]
	if previous != nil {
		previous.terminate(api.CloseBadMessage, "该玩家已在新的连接上登录")
	}
	h.conns[c.playerID] = c
	h.sessions.SetOnline(c.playerID, true)
	ok := c.send(api.ServerMessage{
		Type:             api.MsgWelcome,
		PlayerID:         c.playerID,
		Name:             name,
		FrontendProtocol: api.FrontendProtocol,
		ServerTime:       &now,
	})
	h.mu.Unlock()
	if previous != nil {
		h.logger.Info("新连接顶掉同一玩家的旧连接", zap.String("player_id", c.playerID))
	}
	return ok
}

// unregister 注销连接。
//
// 注意事项：只有它仍是该玩家的当前连接时才清除在线状态并通知房间管理器，否则「新连接
// 顶掉旧连接」时旧连接的收尾会把仍然在线的玩家标成离线。
func (h *Hub) unregister(c *conn) {
	h.mu.Lock()
	if h.conns[c.playerID] != c {
		h.mu.Unlock()
		return
	}
	delete(h.conns, c.playerID)
	// 过期后可能立即重连，旧连接不得在新连接上线后再写离线。
	h.sessions.SetOnline(c.playerID, false)
	h.mu.Unlock()
	if h.rooms != nil {
		h.rooms.PresenceChanged(c.playerID)
	}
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
		if _, badType := err.(*json.UnmarshalTypeError); badType && (msg.Type == api.MsgChat || msg.Type == api.MsgChatSync) {
			c.replyError(msg.RequestID, api.NewError(api.CodeBadMessage, "公屏消息字段类型错误"))
			return true
		}
		h.logger.Debug("消息不是合法 JSON", zap.String("player_id", c.playerID), zap.Error(err))
		c.terminate(api.CloseBadMessage, "消息不是合法的 JSON")
		return false
	}
	// 日志只带 player_id 与消息类型，绝不含 token（docs/server.md）。
	h.logger.Debug("收到客户端消息", zap.String("player_id", c.playerID), zap.String("msg_type", msg.Type))

	switch msg.Type {
	case api.MsgAction, api.MsgSync:
		roomID, ok := h.roomOf(c.playerID)
		if !ok {
			c.replyError(msg.RequestID, api.NewError(api.CodeNotInRoom, "尚未加入任何房间"))
		} else if msg.Type == api.MsgAction {
			c.replyError(msg.RequestID, h.rooms.Action(c.ctx, roomID, c.playerID, msg.RequestID, msg.Action, c.send))
		} else {
			c.replyError(msg.RequestID, h.rooms.Sync(c.ctx, roomID, c.playerID, msg.SinceSeq, c.send))
		}
	case api.MsgChat, api.MsgChatSync:
		if h.rooms == nil {
			c.replyError(msg.RequestID, api.NewError(api.CodeNotInRoom, "尚未加入任何房间"))
		} else {
			c.replyError(msg.RequestID, h.rooms.Chat(c.ctx, c.playerID, msg, c.send))
		}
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

// replyError 只回应未送达房间的请求；Core 对操作的接受或拒绝已由房间经 reply 回应。
func (c *conn) replyError(requestID string, err *api.Error) {
	if err != nil {
		c.send(api.ServerMessage{Type: api.MsgError, RequestID: requestID, Error: err})
	}
}

// touch 刷新心跳计时。
func (c *conn) touch() { c.lastSeen.Store(c.hub.now().UnixNano()) }

// send 序列化并投递一条消息。
//
// 返回值：
//   - bool：false 表示消息没能进入队列（已关闭或队列已满）。
func (c *conn) send(msg api.ServerMessage) bool {
	if c.ctx.Err() != nil {
		return false
	}
	var payload []byte
	var err error
	if msg.Type == api.MsgChat {
		// 公屏严格只发送白名单字段，不携带 state 必需的 private / pending（即使为 null）。
		payload, err = json.Marshal(struct {
			Type string `json:"type"`
			*api.ChatBatch
		}{msg.Type, msg.ChatBatch})
	} else {
		payload, err = json.Marshal(msg)
	}
	if err != nil {
		c.hub.logger.Error("消息序列化失败", zap.String("player_id", c.playerID), zap.String("msg_type", msg.Type), zap.Error(err))
		return false
	}
	if c.ctx.Err() != nil {
		return false
	}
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
// 写协程自己完成关闭握手，不能把尚未写出的关闭帧交给未登记的协程。
func (c *conn) writeLoop() {
	defer c.closeTransport()
	for c.ctx.Err() == nil {
		var err error
		select {
		case payload := <-c.out:
			err = c.write(payload)
		case <-c.pings:
			// 和数据帧相同，不能用房间/连接取消中断写帧，否则库会在发出 4009 前断开。
			ctx, cancel := context.WithTimeout(context.Background(), c.hub.writeTimeout)
			err = c.wsConn.Ping(ctx)
			cancel()
		case <-c.ctx.Done():
			return
		}
		if err != nil {
			c.terminate(0, "")
			c.hub.logger.Debug("出站帧写出失败", zap.String("player_id", c.playerID), zap.Error(err))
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

// closeTransport 在 ctx 取消后读取由 terminate 发布的关闭码与原因。
func (c *conn) closeTransport() {
	if c.closeCode != 0 {
		_ = c.wsConn.Close(websocket.StatusCode(c.closeCode), c.closeReason)
		return
	}
	_ = c.wsConn.CloseNow()
}

// heartbeatLoop 负责心跳：空闲时主动发 WS ping，超过时限未收到任何消息则关闭连接。
//
// 注意事项：ping 只是给中间设备（如 nginx 的 60s 空闲超时）看的，不刷新心跳计时——
// 否则一个只会回 pong 的客户端永远不会超时（docs/server.md）。
func (c *conn) heartbeatLoop() {
	interval := c.hub.heartbeatTimeout / 2
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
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
		c.closeCode = code
		c.closeReason = reason
		c.cancel()
	})
}
