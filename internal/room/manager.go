package room

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"touranki-server/internal/api"
	"touranki-server/internal/session"
)

// 人数与命名约束（README 5.2）。
const (
	MinPlayers  = 3
	MaxPlayers  = 8
	RoomNameMax = 32
	// DefaultRuleset 是客户端未给出 ruleset 时的兜底对象。
	//
	// 注意事项：必须给 Core 一个非 null 的 ruleset —— Core 对缺失 / 为 null 的
	// ruleset 会空指针 panic（core.go:143），空对象会走 Core 的默认值归一。
	DefaultRuleset = `{}`
)

// Sink 是消息投递出口，由 WebSocket hub 实现。
//
// 注意事项（投递契约）：
//   - Deliver 必须立即返回、不得阻塞：房间分发是在持有房间锁时调用它的，慢客户端
//     由实现自行丢弃或异步断开，绝不能拖住整个房间。
//   - Deliver 不得回调本包的公开方法（否则与房间锁互锁）。
//   - 收件人离线时静默忽略。
type Sink interface {
	Deliver(playerID string, msg api.ServerMessage)
}

// Options 构造房间管理器所需的依赖。
type Options struct {
	// Sessions 提供玩家名与在线状态（房间快照里的 name / online 字段）。
	Sessions *session.Store
	// Core 是进程内引擎；必须已构造（生产路径传 tourankicore.New(...)）。
	Core coreEngine
	// Logger 为空时使用 zap.NewNop()。
	Logger *zap.Logger
	// Now 可注入时间源；为空取 time.Now。
	Now func() time.Time
	// NewID 可注入 id 生成器；为空取 crypto/rand。
	NewID func(prefix string) string
}

// Manager 管理全部房间、成员席位与 Core 调用。
//
// 注意事项：
//   - 锁序固定为 manager.mu → room.mu；绝不在持有 room.mu 时获取 manager.mu。
//   - Sink.Deliver 在持有 room.mu 时调用，以保证同一房间的推送顺序与状态变更一致。
//   - 一个玩家同一时刻只能在一个房间内（README §8）。
//   - 房间只在内存中保存，没有落盘与回收策略（README OPEN-5）：空房间立即删除，
//     运行中的房间保留到进程结束。
type Manager struct {
	mu       sync.Mutex
	rooms    map[string]*room
	byPlayer map[string]string

	sessions *session.Store
	bridge   *coreBridge
	logger   *zap.Logger
	now      func() time.Time
	newID    func(prefix string) string

	sinkMu sync.RWMutex
	sink   Sink
}

// room 是一个房间的完整状态。
type room struct {
	mu sync.Mutex

	id         string
	name       string
	phase      string
	host       string
	maxPlayers int
	isPublic   bool
	ruleset    json.RawMessage
	seed       *int64

	members   []member
	gameID    string
	seq       int64
	createdAt time.Time
	startedAt *time.Time
	endedAt   *time.Time
}

// member 是一个席位。
type member struct {
	playerID string
	name     string
	seat     int
}

// New 构造房间管理器。
func New(opts Options) *Manager {
	logger := opts.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	newID := opts.NewID
	if newID == nil {
		newID = randomID
	}
	if opts.Core == nil {
		panic("room: Options.Core is required")
	}
	return &Manager{
		rooms:    make(map[string]*room),
		byPlayer: make(map[string]string),
		sessions: opts.Sessions,
		bridge:   &coreBridge{core: opts.Core, logger: logger},
		logger:   logger,
		now:      now,
		newID:    newID,
	}
}

// SetSink 装配消息出口。
//
// 注意事项：应在开始服务前调用一次；未装配时所有推送静默丢弃（便于单测）。
func (m *Manager) SetSink(sink Sink) {
	m.sinkMu.Lock()
	m.sink = sink
	m.sinkMu.Unlock()
}

// Create 建立房间，创建者成为房主并占用 0 号席位。
//
// 参数：
//   - hostPlayerID string：房主玩家 id（来自会话，非前端输入）。
//   - name string：房间名，1..RoomNameMax 个字符。
//   - maxPlayers int：人数上限，MinPlayers..MaxPlayers。
//   - isPublic bool：是否在大厅公开。
//   - ruleset json.RawMessage：原样透传给 Core 的 ruleset；为空时用 DefaultRuleset。
//   - seed *int64：可选随机种子，nil 表示由 Core 随机生成。
//
// 返回值：
//   - *api.Room：新房间快照。
//   - *api.Error：参数不合法或玩家已在其它房间时非空。
func (m *Manager) Create(hostPlayerID, name string, maxPlayers int, isPublic bool, ruleset json.RawMessage, seed *int64) (*api.Room, *api.Error) {
	nameRunes := utf8.RuneCountInString(name)
	if nameRunes == 0 || nameRunes > RoomNameMax {
		return nil, api.NewError(api.CodeBadMessage, "房间名长度必须在 1..32 个字符之间")
	}
	if maxPlayers < MinPlayers || maxPlayers > MaxPlayers {
		return nil, api.NewError(api.CodeBadMessage, "人数上限必须在 3..8 之间")
	}
	if isJSONNull(ruleset) {
		ruleset = json.RawMessage(DefaultRuleset)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.byPlayer[hostPlayerID]; ok {
		return nil, api.NewError(api.CodeAlreadyInRoom, "你已经在房间 "+existing+" 内")
	}
	created := &room{
		id:         m.uniqueRoomID(),
		name:       name,
		phase:      api.PhaseWaiting,
		host:       hostPlayerID,
		maxPlayers: maxPlayers,
		isPublic:   isPublic,
		ruleset:    ruleset,
		seed:       seed,
		createdAt:  m.now(),
		members:    []member{{playerID: hostPlayerID, name: m.nameOf(hostPlayerID), seat: 0}},
	}
	m.rooms[created.id] = created
	m.byPlayer[hostPlayerID] = created.id

	created.mu.Lock()
	m.pushRoom(created)
	snapshot := m.snapshot(created)
	created.mu.Unlock()

	m.logger.Info("room created", zap.String("room_id", created.id), zap.String("host", hostPlayerID), zap.Int("max_players", maxPlayers))
	return snapshot, nil
}

// Join 让玩家加入房间并占用下一个席位。
//
// 返回值：
//   - *api.Room：加入后的房间快照。
//   - *api.Error：房间不存在 / 已开局 / 已满 / 玩家已在别处时非空。
//
// 注意事项：重复加入同一房间是幂等的，直接返回当前快照。
func (m *Manager) Join(roomID, playerID string) (*api.Room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}
	if other, ok := m.byPlayer[playerID]; ok && other != roomID {
		return nil, api.NewError(api.CodeAlreadyInRoom, "你已经在房间 "+other+" 内")
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if _, seated := created.seatOf(playerID); seated {
		return m.snapshot(created), nil
	}
	if created.phase != api.PhaseWaiting {
		return nil, api.NewError(api.CodeRoomStarted, "对局已开始，无法加入")
	}
	if len(created.members) >= created.maxPlayers {
		return nil, api.NewError(api.CodeRoomFull, "房间已满")
	}
	created.members = append(created.members, member{playerID: playerID, name: m.nameOf(playerID), seat: len(created.members)})
	m.byPlayer[playerID] = roomID
	m.pushRoom(created)
	snapshot := m.snapshot(created)

	m.logger.Info("room joined", zap.String("room_id", roomID), zap.String("player_id", playerID))
	return snapshot, nil
}

// Leave 让玩家离开房间。
//
// 注意事项：对局进行中（running / finished）只把该玩家标记为离线并保留席位，
// 因为中途退出无法回退 Core 的对局状态；未开局时真正移除席位，房主离开则移交给
// 最小席位的剩余成员，房间无人则删除（README OPEN-10 未定项的实现选择）。
func (m *Manager) Leave(roomID, playerID string) (*api.Room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if _, seated := created.seatOf(playerID); !seated {
		return nil, api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	if created.phase != api.PhaseWaiting {
		return m.snapshot(created), nil
	}

	remaining := make([]member, 0, len(created.members))
	for _, existing := range created.members {
		if existing.playerID == playerID {
			continue
		}
		existing.seat = len(remaining)
		remaining = append(remaining, existing)
	}
	created.members = remaining
	if created.host == playerID && len(remaining) > 0 {
		created.host = remaining[0].playerID
	}
	delete(m.byPlayer, playerID)
	removed := len(remaining) == 0
	if removed {
		delete(m.rooms, roomID)
	} else {
		m.pushRoom(created)
	}
	snapshot := m.snapshot(created)

	m.logger.Info("room left", zap.String("room_id", roomID), zap.String("player_id", playerID), zap.Bool("room_removed", removed))
	return snapshot, nil
}

// Start 由房主开始对局：Server 依次调用 Core 的 create 与 start（README 5.2）。
//
// 返回值：
//   - *api.Room：开局后的房间快照。
//   - *api.Error：非房主 / 人数不足 / Core 拒绝时非空（Core 错误码原样透传）。
//
// 注意事项：Core 调用在持有房间锁时进行，因此同一房间的 join / action 不会与开局
// 交错；不同房间之间互不影响。
func (m *Manager) Start(roomID, playerID string) (*api.Room, *api.Error) {
	created, apiErr := m.lookup(roomID)
	if apiErr != nil {
		return nil, apiErr
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if created.host != playerID {
		return nil, api.NewError(api.CodeNotHost, "只有房主可以开始对局")
	}
	if created.phase != api.PhaseWaiting {
		return nil, api.NewError(api.CodeRoomStarted, "对局已经开始")
	}
	if len(created.members) < MinPlayers {
		return nil, api.NewError(api.CodeBadMessage, "至少需要 3 名玩家才能开始")
	}

	gameID := m.newID("g")
	players := make([]map[string]any, 0, len(created.members))
	for _, existing := range created.members {
		players = append(players, map[string]any{"id": existing.playerID, "name": existing.name, "seat": existing.seat})
	}
	createAction, err := json.Marshal(map[string]any{
		"type":    "create",
		"players": players,
		"ruleset": created.ruleset,
		"seed":    created.seed,
	})
	if err != nil {
		return nil, api.NewError(api.CodeInternal, "无法构造开局参数")
	}

	createState, callErr := m.bridge.call(context.Background(), coreRequest{
		Protocol:  api.CoreProtocol,
		RequestID: m.newID("c"),
		GameID:    gameID,
		Action:    createAction,
	})
	if callErr != nil {
		return nil, api.NewError(api.CodeInternal, "引擎暂时不可用")
	}
	if !createState.ok {
		return nil, createState.err
	}
	startState, callErr := m.bridge.call(context.Background(), coreRequest{
		Protocol:  api.CoreProtocol,
		RequestID: m.newID("c"),
		GameID:    gameID,
		Action:    json.RawMessage(`{"type":"start"}`),
	})
	if callErr != nil {
		return nil, api.NewError(api.CodeInternal, "引擎暂时不可用")
	}
	if !startState.ok {
		return nil, startState.err
	}

	startedAt := m.now()
	created.gameID = gameID
	created.phase = api.PhaseRunning
	created.startedAt = &startedAt
	created.seq = startState.seq
	m.pushRoom(created)
	m.pushOutcome(created, startState)
	snapshot := m.snapshot(created)

	m.logger.Info("room started", zap.String("room_id", roomID), zap.String("game_id", gameID), zap.Int("players", len(created.members)))
	return snapshot, nil
}

// Action 把一条玩家操作转发给 Core，并按可见性分发给房间成员（README §6.4、§7）。
//
// 参数：
//   - ctx context.Context：调用上下文。
//   - roomID string：房间 id。
//   - playerID string：发起玩家（由会话决定，非前端输入）。
//   - requestID string：前端请求 id，原样回带给发起人。
//   - action json.RawMessage：Core 的 action 对象，原样转发。
//
// 返回值：
//   - *api.Error：请求根本没到达对局时（房间不存在 / 不是成员）非空，供调用方记录。
//
// 注意事项：无论成功失败，本方法都会自行投递 `response` 消息，并保证它先于该操作
// 引起的 `state` / `events`（README 6.5）。失败不改变任何状态（Core 保证）。
func (m *Manager) Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage) *api.Error {
	created, apiErr := m.lookup(roomID)
	if apiErr != nil {
		return apiErr
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if _, seated := created.seatOf(playerID); !seated {
		return api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	if created.gameID == "" {
		m.deliver(playerID, responseMessage(requestID, false, api.NewError(api.CodeForbidden, "对局尚未开始")))
		return nil
	}

	result, callErr := m.bridge.call(ctx, coreRequest{
		Protocol:  api.CoreProtocol,
		RequestID: requestID,
		GameID:    created.gameID,
		From:      playerID,
		Action:    action,
	})
	if callErr != nil {
		m.deliver(playerID, responseMessage(requestID, false, api.NewError(api.CodeInternal, "引擎暂时不可用")))
		return nil
	}

	m.deliver(playerID, responseMessage(requestID, result.ok, result.err))
	if !result.ok {
		return nil
	}
	created.seq = result.seq
	m.pushOutcome(created, result)
	if result.finished && created.phase != api.PhaseFinished {
		endedAt := m.now()
		created.phase = api.PhaseFinished
		created.endedAt = &endedAt
		m.pushRoom(created)
	}
	return nil
}

// State 返回某玩家的对局视图（README 5.4）。
//
// 参数：
//   - roomID string：房间 id。
//   - playerID string：请求者，必须是房间成员。
//   - sinceSeq *int64：给出时返回 seq 大于它的可见事件；为空时只返回全量状态。
//
// 返回值：
//   - *api.RoomState：房间快照 + 该玩家可见的状态 / 私有信息 / 待处理选择。
//   - *api.Error：房间不存在、不是成员或 Core 拒绝时非空。
func (m *Manager) State(roomID, playerID string, sinceSeq *int64) (*api.RoomState, *api.Error) {
	created, apiErr := m.lookup(roomID)
	if apiErr != nil {
		return nil, apiErr
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if _, seated := created.seatOf(playerID); !seated {
		return nil, api.NewError(api.CodeForbidden, "你不是该房间成员")
	}
	snapshot := m.snapshot(created)
	if created.gameID == "" {
		return &api.RoomState{Room: snapshot}, nil
	}

	action, err := json.Marshal(map[string]any{"type": "state", "viewer": playerID, "since_seq": sinceSeq})
	if err != nil {
		return nil, api.NewError(api.CodeInternal, "无法构造状态查询")
	}
	result, callErr := m.bridge.call(context.Background(), coreRequest{
		Protocol:  api.CoreProtocol,
		RequestID: m.newID("c"),
		GameID:    created.gameID,
		Action:    action,
	})
	if callErr != nil {
		return nil, api.NewError(api.CodeInternal, "引擎暂时不可用")
	}
	if !result.ok {
		return nil, result.err
	}

	view := &api.RoomState{Room: snapshot, Seq: result.seq, State: result.state, Private: result.views[playerID].Private}
	if result.pendingTo == playerID {
		view.Pending = result.pending
	}
	if sinceSeq != nil {
		view.Events = eventsFor(result, playerID)
	}
	return view, nil
}

// Snapshot 返回房间快照。
func (m *Manager) Snapshot(roomID string) (*api.Room, *api.Error) {
	created, apiErr := m.lookup(roomID)
	if apiErr != nil {
		return nil, apiErr
	}
	created.mu.Lock()
	defer created.mu.Unlock()
	return m.snapshot(created), nil
}

// List 返回大厅可见的房间（waiting 且 is_public），按创建时间升序。
func (m *Manager) List() []*api.Room {
	m.mu.Lock()
	candidates := make([]*room, 0, len(m.rooms))
	for _, created := range m.rooms {
		candidates = append(candidates, created)
	}
	m.mu.Unlock()

	listed := make([]*api.Room, 0, len(candidates))
	for _, created := range candidates {
		created.mu.Lock()
		if created.phase == api.PhaseWaiting && created.isPublic {
			listed = append(listed, m.snapshot(created))
		}
		created.mu.Unlock()
	}
	sort.Slice(listed, func(i, j int) bool { return listed[i].CreatedAt.Before(listed[j].CreatedAt) })
	return listed
}

// RoomOf 返回玩家当前所在房间。
//
// 返回值：
//   - string：房间 id。
//   - bool：玩家不在任何房间时为 false。
func (m *Manager) RoomOf(playerID string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	roomID, ok := m.byPlayer[playerID]
	return roomID, ok
}

// PresenceChanged 在玩家上下线后广播房间快照。
//
// 注意事项：由 WebSocket hub 在连接建立 / 断开时调用；玩家不在房间时静默返回。
func (m *Manager) PresenceChanged(playerID string) {
	roomID, ok := m.RoomOf(playerID)
	if !ok {
		return
	}
	m.mu.Lock()
	created, found := m.rooms[roomID]
	m.mu.Unlock()
	if !found {
		return
	}
	created.mu.Lock()
	defer created.mu.Unlock()
	m.pushRoom(created)
}

// lookup 按 id 取房间。
func (m *Manager) lookup(roomID string) (*room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}
	return created, nil
}

// nameOf 取玩家名；会话缺失时给一个中性占位名。
func (m *Manager) nameOf(playerID string) string {
	if m.sessions != nil {
		if found, ok := m.sessions.Lookup(playerID); ok {
			return found.Name
		}
	}
	return "玩家"
}

// uniqueRoomID 生成一个未被占用的房间 id；调用方必须持有 manager.mu。
func (m *Manager) uniqueRoomID() string {
	for {
		candidate := m.newID("r")
		if _, taken := m.rooms[candidate]; !taken {
			return candidate
		}
	}
}

// snapshot 构造房间快照；调用方必须持有 created.mu。
func (m *Manager) snapshot(created *room) *api.Room {
	players := make([]api.RoomPlayer, 0, len(created.members))
	for _, existing := range created.members {
		players = append(players, api.RoomPlayer{
			PlayerID: existing.playerID,
			Name:     existing.name,
			Seat:     existing.seat,
			Online:   m.sessions != nil && m.sessions.IsOnline(existing.playerID),
		})
	}
	snapshot := &api.Room{
		RoomID:       created.id,
		Name:         created.name,
		Phase:        created.phase,
		HostPlayerID: created.host,
		MaxPlayers:   created.maxPlayers,
		IsPublic:     created.isPublic,
		Players:      players,
		Ruleset:      created.ruleset,
		CreatedAt:    created.createdAt,
		StartedAt:    created.startedAt,
		FinishedAt:   created.endedAt,
	}
	if created.gameID != "" {
		gameID := created.gameID
		snapshot.GameID = &gameID
	}
	return snapshot
}

// pushRoom 把房间快照推给全部成员。
//
// 注意事项：调用方必须持有 created.mu —— 投递顺序必须与状态变更顺序一致。
func (m *Manager) pushRoom(created *room) {
	snapshot := m.snapshot(created)
	for _, existing := range created.members {
		m.deliver(existing.playerID, api.ServerMessage{Type: api.MsgRoom, Room: snapshot})
	}
}

// pushOutcome 按收件人切分并投递 state / events。
//
// 注意事项：调用方必须持有 created.mu。
func (m *Manager) pushOutcome(created *room, result outcome) {
	for _, existing := range created.members {
		for _, message := range messagesFor(result, existing.playerID) {
			m.deliver(existing.playerID, message)
		}
	}
}

// deliver 把一条消息交给投递出口；未装配出口或收件人离线时静默丢弃。
func (m *Manager) deliver(playerID string, message api.ServerMessage) {
	m.sinkMu.RLock()
	sink := m.sink
	m.sinkMu.RUnlock()
	if sink == nil {
		return
	}
	sink.Deliver(playerID, message)
}

// seatOf 返回成员席位；调用方必须持有 created.mu。
func (created *room) seatOf(playerID string) (int, bool) {
	for _, existing := range created.members {
		if existing.playerID == playerID {
			return existing.seat, true
		}
	}
	return 0, false
}

// responseMessage 构造一条对某次 action 的应答。
func responseMessage(requestID string, ok bool, apiErr *api.Error) api.ServerMessage {
	accepted := ok
	return api.ServerMessage{Type: api.MsgResponse, RequestID: requestID, OK: &accepted, Error: apiErr}
}

func errRoomNotFound() *api.Error { return api.NewError(api.CodeRoomNotFound, "房间不存在") }

func randomID(prefix string) string {
	buf := make([]byte, 5)
	if _, err := rand.Read(buf); err != nil {
		panic("room: crypto/rand unavailable: " + err.Error())
	}
	return prefix + "-" + hex.EncodeToString(buf)
}
