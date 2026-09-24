package room

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"
	tourankicore "touranki-core"

	"touranki-server/internal/api"
	"touranki-server/internal/session"
)

// 人数与命名约束（docs/server.md）。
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
	// TurnTimeout 是单个回合的时限；<=0 表示关闭回合计时。默认 60 秒。
	TurnTimeout time.Duration
	// TimeoutStrikes 是判认输所需的连续超时次数；<=0 时取默认值 3。
	TimeoutStrikes int
	// DisconnectGrace 是行动者掉线后的宽限时间；<=0 时取默认值 120 秒。
	DisconnectGrace time.Duration
	// BotActionDelay 是测试 Bot 每步之间的展示间隔；为 0 时取默认值，负值表示立即行动。
	BotActionDelay time.Duration
}

// 回合计时的默认值（docs/server.md 的实现选择）。
const (
	defaultTurnTimeout     = 60 * time.Second
	defaultTimeoutStrikes  = 3
	defaultDisconnectGrace = 120 * time.Second
	defaultBotActionDelay  = 350 * time.Millisecond
)

// Manager 管理全部房间、成员席位与 Core 调用。
//
// 注意事项：
//   - 锁序固定为 manager.mu → room.mu；绝不在持有 room.mu 时获取 manager.mu。
//   - Sink.Deliver 在持有 room.mu 时调用，以保证同一房间的推送顺序与状态变更一致。
//   - 一个玩家同一时刻只能在一个房间内（docs/server.md）。
//   - 房间只在内存中保存，没有落盘与回收策略（docs/server.md）：空房间立即删除，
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

	turnTimeout     time.Duration
	timeoutStrikes  int
	disconnectGrace time.Duration
	botActionDelay  time.Duration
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

	// 回合状态（由每次 Core 响应刷新，供计时器与快照使用）。
	turnPlayer   string
	turnStep     string
	round        int
	pendingRaw   json.RawMessage
	pendingTo    string
	deadline     time.Time
	offlineSince time.Time
	// result 是 Server 侧的对局结论（认输）。
	result *api.RoomResult
	// lastOutcome 缓存全员私有视图；仅用于终局时公开所有角色卡。
	lastOutcome outcome
}

// member 是一个当前房间成员；进行中的 Core 席位独立保存在 Core 状态里。
type member struct {
	playerID string
	name     string
	seat     int
	// ready 是准备标记：准备阶段由玩家自己设置，房主开局要求全员就绪。
	ready bool
	bot   bool
	// timeouts 是连续超时次数；同一个自己的回合内最多记 1 次（一个回合有多个步骤），
	// 玩家自己成功行动后清零（OPEN-10：连续超时判认输）。
	timeouts int
	// lastStrikeRound 是最后一次被记超时的轮次，用于「同一个自己的回合只记一次」。
	lastStrikeRound int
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
	turnTimeout := opts.TurnTimeout
	if turnTimeout == 0 {
		turnTimeout = defaultTurnTimeout
	}
	if turnTimeout < 0 {
		turnTimeout = 0 // 负值表示关闭回合计时
	}
	strikes := opts.TimeoutStrikes
	if strikes <= 0 {
		strikes = defaultTimeoutStrikes
	}
	grace := opts.DisconnectGrace
	if grace <= 0 {
		grace = defaultDisconnectGrace
	}
	botDelay := opts.BotActionDelay
	if botDelay == 0 {
		botDelay = defaultBotActionDelay
	}
	if botDelay < 0 {
		botDelay = 0
	}
	return &Manager{
		rooms:    make(map[string]*room),
		byPlayer: make(map[string]string),
		sessions: opts.Sessions,
		bridge:   &coreBridge{core: opts.Core, logger: logger},
		logger:   logger,
		now:      now,
		newID:    newID,

		turnTimeout:     turnTimeout,
		timeoutStrikes:  strikes,
		disconnectGrace: grace,
		botActionDelay:  botDelay,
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
	created.members = append(created.members, member{playerID: playerID, name: m.nameOf(playerID), seat: len(created.members), ready: false})
	m.byPlayer[playerID] = roomID
	m.pushRoom(created)
	snapshot := m.snapshot(created)

	m.logger.Info("room joined", zap.String("room_id", roomID), zap.String("player_id", playerID))
	return snapshot, nil
}

// SetBots 把房间里的测试 Bot 数量调整为 count。只有房主能在开局前调用；
// Bot 自动准备、视为在线，并由 Server 按 Core 给出的合法状态代为行动。
func (m *Manager) SetBots(roomID, playerID string, count int) (*api.Room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if created.host != playerID {
		return nil, api.NewError(api.CodeNotHost, "只有房主可以调整测试 Bot")
	}
	if created.phase != api.PhaseWaiting {
		return nil, api.NewError(api.CodeRoomStarted, "对局已经开始")
	}

	humans := 0
	for _, existing := range created.members {
		if !existing.bot {
			humans++
		}
	}
	maxBots := created.maxPlayers - humans
	if count < 0 || count > maxBots {
		return nil, api.NewError(api.CodeBadMessage, fmt.Sprintf("测试 Bot 数量必须在 0..%d 之间", maxBots))
	}

	next := make([]member, 0, humans+count)
	keptBots := 0
	for _, existing := range created.members {
		if existing.bot {
			if keptBots >= count {
				continue
			}
			keptBots++
		}
		existing.seat = len(next)
		next = append(next, existing)
	}
	for keptBots < count {
		keptBots++
		next = append(next, member{
			playerID: m.newID("bot"),
			name:     fmt.Sprintf("测试 Bot %d", keptBots),
			seat:     len(next),
			ready:    true,
			bot:      true,
		})
	}
	created.members = next
	m.pushRoom(created)
	snapshot := m.snapshot(created)
	m.logger.Info("room bots changed", zap.String("room_id", roomID), zap.Int("bots", count))
	return snapshot, nil
}

// Leave 让玩家离开房间。
//
// 注意事项：对局进行中（running / finished）保留 Core 席位，但解除玩家与房间的
// 当前成员关系；玩家随后可以创建或加入别的房间。未开局时真正移除席位。房主在
// 等待阶段离开时只会把房主身份移交给真人；若没有真人留下则删除房间。
func (m *Manager) Leave(roomID, playerID string) (*api.Room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	_, seated := created.memberOf(playerID)
	if !seated {
		return nil, api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	if created.phase != api.PhaseWaiting {
		remaining := make([]member, 0, len(created.members)-1)
		for _, existing := range created.members {
			if existing.playerID != playerID {
				remaining = append(remaining, existing)
			}
		}
		created.members = remaining
		if created.host == playerID {
			created.host = ""
			for _, existing := range remaining {
				if !existing.bot {
					created.host = existing.playerID
					break
				}
			}
		}
		if mapped, exists := m.byPlayer[playerID]; exists && mapped == roomID {
			delete(m.byPlayer, playerID)
		}
		m.pushRoom(created)
		snapshot := m.snapshot(created)
		m.logger.Info("room member left",
			zap.String("room_id", roomID),
			zap.String("player_id", playerID),
			zap.String("phase", created.phase),
		)
		return snapshot, nil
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
	nextHost := ""
	for _, existing := range remaining {
		if !existing.bot {
			nextHost = existing.playerID
			break
		}
	}
	delete(m.byPlayer, playerID)
	removed := nextHost == ""
	if removed {
		created.members = nil
		delete(m.rooms, roomID)
	} else {
		if created.host == playerID {
			created.host = nextHost
		}
		m.pushRoom(created)
	}
	snapshot := m.snapshot(created)

	m.logger.Info("room left", zap.String("room_id", roomID), zap.String("player_id", playerID), zap.Bool("room_removed", removed))
	return snapshot, nil
}

// Start 由房主开始对局：Server 依次调用 Core 的 create 与 start（docs/server.md）。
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
	if notReady := created.notReadyMembers(); len(notReady) > 0 {
		return nil, api.NewError(api.CodeRoomNotReady, "还有玩家没有准备："+strings.Join(notReady, "、"))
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
	m.armDeadline(created, startState)
	m.pushRoom(created)
	m.pushOutcome(created, startState)
	snapshot := m.snapshot(created)

	m.logger.Info("room started", zap.String("room_id", roomID), zap.String("game_id", gameID), zap.Int("players", len(created.members)))
	go m.driveBots(roomID)
	return snapshot, nil
}

// Action 把一条玩家操作转发给 Core，并按可见性分发给房间成员（docs/server.md）。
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
// 引起的 `state` / `events`（docs/server.md）。失败不改变任何状态（Core 保证）。
func (m *Manager) Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage) *api.Error {
	_, apiErr := m.applyAction(ctx, roomID, playerID, requestID, action, false)
	return apiErr
}

// applyAction 是 Action 的内部实现。
//
// 参数：
//   - autoPlayed bool：true 表示 Server 代打（测试 Bot 或超时处理）；不会清零真人玩家的
//     连续超时计数，也不会重复启动 Bot 驱动器。
//
// 返回值：
//   - applied bool：Core **接受并应用**了这次动作（ok:true）。被 Core 拒绝（ok:false）时
//     为 false —— 代打靠它判断「这个候选没打出去，换下一个」，因此不能用返回的 error 代替
//     （error 只表示请求没能送达对局：房间不存在 / 不是成员）。
//   - apiErr *api.Error：请求未能送达对局时的错误。
func (m *Manager) applyAction(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage, autoPlayed bool) (bool, *api.Error) {
	created, apiErr := m.lookup(roomID)
	if apiErr != nil {
		return false, apiErr
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if _, seated := created.seatOf(playerID); !seated {
		return false, api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	if created.gameID == "" {
		m.deliver(playerID, responseMessage(requestID, false, api.NewError(api.CodeForbidden, "对局尚未开始")))
		return false, nil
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
		return false, nil
	}

	m.deliver(playerID, responseMessage(requestID, result.ok, result.err))
	if !result.ok {
		return false, nil
	}
	created.seq = result.seq
	if !autoPlayed {
		if current, ok := created.memberOf(playerID); ok {
			current.timeouts = 0 // 玩家自己的成功行动清零「连续超时」
		}
	}
	m.pushOutcome(created, result)
	if result.finished && created.phase != api.PhaseFinished {
		endedAt := m.now()
		created.phase = api.PhaseFinished
		created.endedAt = &endedAt
		m.pushRoom(created)
		return true, nil
	}
	m.armDeadline(created, result)
	m.pushRoom(created) // 刷新回合时限（前端据此渲染倒计时）
	if !autoPlayed {
		go m.driveBots(roomID)
	}
	return true, nil
}

// State 返回某玩家的对局视图（docs/server.md）。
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
		// 尚未开局：没有任何属于玩家的对局内操作（docs/server.md 的 legal_actions 为空数组）。
		return &api.RoomState{Room: snapshot, LegalActions: legalActionsEmpty}, nil
	}

	// 终局查询需要全员的私有角色卡（认输时 Core 本身仍处于 running）；
	// 普通查询仍只让 Core 返回请求者的视图，不能提前公开其他人的身份。
	viewer := playerID
	if created.phase == api.PhaseFinished {
		viewer = ""
	}
	action, err := json.Marshal(map[string]any{"type": "state", "viewer": viewer, "since_seq": sinceSeq})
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

	// 房间因 Core 胜负或 Server 认输进入终局后，所有角色卡都成为公开信息。
	publicState := result.state
	legalActions := legalActionsEmpty
	waitingFor := ""
	if created.phase == api.PhaseFinished {
		publicState = revealAllRoles(publicState, result.views)
	} else {
		legalActions = m.legalActionsFor(created.gameID, playerID)
		waitingFor = result.pendingTo
	}
	view := &api.RoomState{
		Room:         snapshot,
		Seq:          result.seq,
		State:        publicState,
		Private:      result.views[playerID].Private,
		LegalActions: legalActions,
		WaitingFor:   waitingFor,
	}
	if created.phase == api.PhaseRunning && result.pendingTo == playerID {
		view.Pending = result.pending
	}
	if sinceSeq != nil {
		view.Events = eventsFor(result, playerID, 0)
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
			Online:   existing.bot || (m.sessions != nil && m.sessions.IsOnline(existing.playerID)),
			Bot:      existing.bot,
			Ready:    existing.ready,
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
		TurnPlayer:   created.turnPlayer,
		Result:       created.result,
	}
	// 回合时限只在「进行中、未认输、行动者仍在本房间且在线」时给出。
	turnMember, turnSeated := created.memberOf(created.turnPlayer)
	turnOnline := turnSeated &&
		(turnMember.bot || m.sessions == nil || m.sessions.IsOnline(created.turnPlayer))
	if created.phase == api.PhaseRunning && created.result == nil && !created.deadline.IsZero() && turnOnline {
		deadline := created.deadline
		snapshot.TurnDeadline = &deadline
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
// 注意事项：调用方必须持有 created.mu。state 消息另带两项按收件人算的信息（docs/server.md）：
// legal_actions（该收件人此刻能提交的全部 action）与 waiting_for（当前询问的归属玩家）。
func (m *Manager) pushOutcome(created *room, result outcome) {
	terminal := result.finished || created.phase == api.PhaseFinished
	if terminal {
		result.state = revealAllRoles(result.state, result.views)
		result.pending = nil
		result.pendingTo = ""
	}
	if result.ok {
		created.lastOutcome = result
	}
	for _, existing := range created.members {
		messages := messagesFor(result, existing.playerID)
		for index := range messages {
			if messages[index].Type != api.MsgState {
				continue
			}
			if terminal {
				messages[index].LegalActions = legalActionsEmpty
			} else {
				messages[index].LegalActions = m.legalActionsFor(created.gameID, existing.playerID)
			}
			messages[index].WaitingFor = result.pendingTo
		}
		for _, message := range messages {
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

// legalActionsFor 取某收件人此刻可以合法提交的 action 列表（docs/server.md）。
//
// 参数：
//   - gameID string：对局 id。
//   - playerID string：收件玩家 id。
//
// 返回值：可直接下发的 JSON 数组；Core 不可用（含 panic）时返回空数组并记日志。
//
// 注意事项：合法动作是按**收件人**算的（pending 归属者能回应、其他人只能等待），
// 因此绝不能给全房间复用同一份列表。
func (m *Manager) legalActionsFor(gameID, playerID string) json.RawMessage {
	actions, err := m.bridge.legalActions(gameID, playerID)
	if err != nil {
		m.logger.Warn("legal actions unavailable",
			zap.String("game_id", gameID),
			zap.String("player_id", playerID),
			zap.Error(err),
		)
	}
	return actions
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

// Ready 设置玩家的准备标记（仅准备阶段；进行中返回 ROOM_STARTED）。
//
// 返回值：更新后的房间快照；调用失败时为错误码。
func (m *Manager) Ready(roomID, playerID string, ready bool) (*api.Room, *api.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}

	created.mu.Lock()
	defer created.mu.Unlock()
	if created.phase != api.PhaseWaiting {
		return nil, api.NewError(api.CodeRoomStarted, "对局已经开始")
	}
	current, seated := created.memberOf(playerID)
	if !seated {
		return nil, api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	current.ready = ready
	m.pushRoom(created)
	m.logger.Info("room ready changed", zap.String("room_id", roomID), zap.String("player_id", playerID), zap.Bool("ready", ready))
	return m.snapshot(created), nil
}

// Tick 推进所有进行中房间的回合计时。
//
// 参数：
//   - now time.Time：当前时刻（由调用方注入，测试可直接喂时间）。
//
// 注意事项：由 main 的 1 秒 ticker 调用；超时的处理是「替行动者走一步合法动作」，
// 不改变 Core 的权威性（合法性仍由 Core 判定，非法代打只会被拒并记录）。
func (m *Manager) Tick(now time.Time) {
	for _, created := range m.runningRooms() {
		m.tickRoom(created, now)
	}
}

// runningRooms 返回全部房间指针的快照（不加房间锁）。
func (m *Manager) runningRooms() []*room {
	m.mu.Lock()
	defer m.mu.Unlock()
	rooms := make([]*room, 0, len(m.rooms))
	for _, created := range m.rooms {
		rooms = append(rooms, created)
	}
	return rooms
}

// driveBots 连续推进当前的测试 Bot，直到轮到真人、对局结束或没有可接受动作。
// 每一步仍经 applyAction 与 Core 校验；Server 不复制游戏规则。
func (m *Manager) driveBots(roomID string) {
	const actionLimit = 256
	for range actionLimit {
		created, apiErr := m.lookup(roomID)
		if apiErr != nil {
			return
		}

		created.mu.Lock()
		if created.phase != api.PhaseRunning || created.result != nil || !created.isBot(created.turnPlayer) {
			created.mu.Unlock()
			return
		}
		actor := created.turnPlayer
		step := created.turnStep
		gameID := created.gameID
		created.mu.Unlock()

		legal, err := m.bridge.legal(gameID, actor)
		if err != nil {
			m.logger.Warn("bot legal actions unavailable",
				zap.String("room_id", roomID), zap.String("player_id", actor), zap.Error(err))
			return
		}
		actions := automaticActions(legal, true)
		if len(actions) == 0 {
			m.logger.Warn("bot has no automatic action",
				zap.String("room_id", roomID), zap.String("player_id", actor), zap.String("step", step))
			return
		}

		if m.botActionDelay > 0 {
			time.Sleep(m.botActionDelay)
		}
		played := false
		for _, action := range actions {
			applied, actionErr := m.applyAction(context.Background(), roomID, actor, m.newID("c"), action, true)
			if actionErr != nil || !applied {
				continue
			}
			played = true
			break
		}
		if !played {
			m.logger.Warn("bot automatic actions rejected",
				zap.String("room_id", roomID), zap.String("player_id", actor), zap.String("step", step))
			return
		}
	}
	m.logger.Warn("bot action limit reached", zap.String("room_id", roomID))
}

// tickRoom 处理单个房间的计时：掉线宽限、回合超时与认输判定。
func (m *Manager) tickRoom(created *room, now time.Time) {
	created.mu.Lock()
	if created.phase != api.PhaseRunning || created.result != nil || created.deadline.IsZero() || created.turnPlayer == "" {
		created.mu.Unlock()
		return
	}
	actor := created.turnPlayer
	step := created.turnStep
	current, seated := created.memberOf(actor)
	online := seated &&
		(current.bot || m.sessions == nil || m.sessions.IsOnline(actor))

	if !online {
		// 掉线宽限：期间不计超时，等重连；宽限用完按认输处理。
		if created.offlineSince.IsZero() {
			created.offlineSince = now
			created.mu.Unlock()
			m.pushRoom(created)
			m.logger.Info("turn paused: actor offline", zap.String("room_id", created.id), zap.String("player_id", actor))
			return
		}
		expired := now.Sub(created.offlineSince) >= m.disconnectGrace
		created.mu.Unlock()
		if expired {
			m.concede(created, actor, "disconnect")
		}
		return
	}
	if !created.offlineSince.IsZero() {
		created.offlineSince = time.Time{}
	}
	if now.Before(created.deadline) {
		created.mu.Unlock()
		return
	}

	// Core 的 legal_actions 是唯一规则来源；Server 只决定保守的代打优先级。
	gameID := created.gameID
	created.mu.Unlock()
	legal, legalErr := m.bridge.legal(gameID, actor)
	actions := automaticActions(legal, false)
	if legalErr != nil {
		m.logger.Warn("auto play legal actions unavailable",
			zap.String("room_id", created.id), zap.String("player_id", actor), zap.Error(legalErr))
	}

	played := false
	for _, action := range actions {
		applied, apiErr := m.applyAction(context.Background(), created.id, actor, m.newID("c"), action, true)
		if apiErr != nil || !applied {
			// 注意：Core 拒绝动作时 apiErr 为 nil（响应已按 protocol 回给该玩家），必须看 applied，
			// 否则「必须攻击」的玩家会被当成「pass 成功」，攻击回退永不执行。
			m.logger.Warn("auto play attempt rejected",
				zap.String("room_id", created.id), zap.String("player_id", actor),
				zap.String("step", step), zap.Any("action", json.RawMessage(action)), zap.Error(apiErr))
			continue
		}
		played = true
		break
	}
	if !played {
		// 没有可代打的动作（或全部被拒）：顺延时限并记录，不计数 —— 超时算在玩家头上
		// 的前提是「替他打得动」，打不动说明是代打/引擎这一侧的问题。
		created.mu.Lock()
		created.deadline = now.Add(m.turnTimeout)
		created.mu.Unlock()
		m.logger.Warn("turn timeout without a legal auto play",
			zap.String("room_id", created.id), zap.String("player_id", actor), zap.String("step", step))
		return
	}

	m.logger.Info("turn timeout: auto play",
		zap.String("room_id", created.id), zap.String("player_id", actor), zap.String("step", step))

	created.mu.Lock()
	current, seated = created.memberOf(actor)
	if !seated || created.result != nil || created.phase != api.PhaseRunning {
		created.mu.Unlock()
		return
	}
	// 同一回合内多次超时只记一次：一个回合有移动/场所/攻击多个步骤。
	if current.lastStrikeRound != created.round {
		current.timeouts++
		current.lastStrikeRound = created.round
	}
	strikes := current.timeouts
	created.mu.Unlock()

	if strikes >= m.timeoutStrikes {
		m.concede(created, actor, "timeout")
	}
}

// automaticActions 将 Core 枚举的合法动作按代打策略排序，不自行推导目标、能力或装备规则。
func automaticActions(legal []tourankicore.LegalAction, bot bool) []json.RawMessage {
	if len(legal) == 0 {
		return nil
	}

	prompt := false
	for _, action := range legal {
		if action.PromptID != "" {
			prompt = true
			break
		}
	}

	const priorities = 8
	buckets := make([][]json.RawMessage, priorities)
	for _, action := range legal {
		if prompt && action.PromptID == "" {
			continue
		}
		encoded, err := json.Marshal(action)
		if err != nil {
			continue
		}
		priority := automaticActionPriority(action, prompt, bot)
		buckets[priority] = append(buckets[priority], encoded)
	}

	actions := make([]json.RawMessage, 0, len(legal))
	for _, bucket := range buckets {
		actions = append(actions, bucket...)
	}
	return actions
}

func automaticActionPriority(action tourankicore.LegalAction, prompt, bot bool) int {
	if prompt {
		if action.Type == "pass" {
			return 0
		}
		if action.Type == "respond" {
			var value bool
			if err := json.Unmarshal(action.Value, &value); err == nil && !value {
				return 1
			}
			return 2
		}
		return 7
	}

	if bot {
		switch action.Type {
		case "attack":
			return 0
		case "move":
			if action.Mode == "dice" {
				return 1
			}
			return 2
		case "pass":
			return 3
		case "area":
			return 4
		case "reveal":
			return 5
		case "ability":
			return 6
		default:
			return 7
		}
	}

	switch action.Type {
	case "pass":
		return 0
	case "move":
		if action.Mode == "dice" {
			return 1
		}
		return 2
	case "area":
		return 3
	case "attack":
		return 4
	case "reveal":
		return 5
	case "ability":
		return 6
	default:
		return 7
	}
}

// concede 以「认输」结束房间。
//
// 注意事项：这是 Server 侧的结论（原因与认输者记在 Room.Result 上）；Core 的
// state.result 保持原样，规则意义上的胜负仍由 Core 给出。房间进入 finished 后
// 不再接受行动，也不再计时。
func (m *Manager) concede(created *room, playerID, cause string) {
	created.mu.Lock()
	defer created.mu.Unlock()
	if created.result != nil || created.phase != api.PhaseRunning {
		return
	}
	endedAt := m.now()
	created.phase = api.PhaseFinished
	created.endedAt = &endedAt
	created.deadline = time.Time{}
	created.offlineSince = time.Time{}
	created.result = &api.RoomResult{Reason: "conceded", Cause: cause, Conceder: playerID, At: endedAt}
	m.pushRoom(created)
	if created.lastOutcome.ok {
		final := created.lastOutcome
		final.finished = true
		final.events = nil
		m.pushOutcome(created, final)
	}
	m.logger.Info("room conceded",
		zap.String("room_id", created.id), zap.String("player_id", playerID), zap.String("cause", cause))
}

// armDeadline 用一次 Core 结果的回合信息刷新计时状态。
//
// 注意事项：行动者是「有 pending 时待回应的人，否则是当前回合玩家」；对局结束、
// 未在进行中或关闭了回合计时时清空时限。调用方必须持有 created.mu。
func (m *Manager) armDeadline(created *room, result outcome) {
	actor := result.pendingTo
	if actor == "" {
		actor = result.turnPlayer
	}
	created.turnPlayer = actor
	created.turnStep = result.turnStep
	created.round = result.round
	created.pendingRaw = result.pending
	created.pendingTo = result.pendingTo
	if created.phase != api.PhaseRunning || result.finished || actor == "" || m.turnTimeout <= 0 {
		created.deadline = time.Time{}
		return
	}
	created.deadline = m.now().Add(m.turnTimeout)
	created.offlineSince = time.Time{}
}

// memberOf 返回成员指针（可直接改字段）；调用方必须持有 created.mu。
func (created *room) memberOf(playerID string) (*member, bool) {
	for index := range created.members {
		if created.members[index].playerID == playerID {
			return &created.members[index], true
		}
	}
	return nil, false
}

// isBot 判断席位是否由 Server 驱动；调用方必须持有 created.mu。
func (created *room) isBot(playerID string) bool {
	current, ok := created.memberOf(playerID)
	return ok && current.bot
}

// notReadyMembers 返回尚未准备的成员名；调用方必须持有 created.mu。
func (created *room) notReadyMembers() []string {
	names := make([]string, 0, len(created.members))
	for _, existing := range created.members {
		if !existing.ready {
			names = append(names, existing.name)
		}
	}
	return names
}
