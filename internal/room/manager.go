package room

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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
	// DefaultRuleset 未指定时由 Core 归一为基础规则。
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
	Expire(playerID string)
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
	// TurnTimeout 是单步操作的时限；负值关闭，零值默认 60 秒。
	TurnTimeout time.Duration
	// TimeoutStrikes 是判认输所需的连续超时次数；<=0 时取默认值 3。
	TimeoutStrikes int
	// DisconnectGrace 是行动者掉线后的宽限时间；<=0 时取默认值 120 秒。
	DisconnectGrace time.Duration
	// BotActionDelay 是测试 Bot 每步之间的展示间隔；为 0 时取默认值，负值表示立即行动。
	BotActionDelay time.Duration
	// AfterFunc 异步安排单步任务，返回非阻塞取消函数。
	AfterFunc func(time.Duration, func()) func()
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
//   - 房间按各阶段的固定期限回收，最后一名真人主动离开时立即回收。
type Manager struct {
	mu       sync.Mutex
	rooms    map[string]*room
	byPlayer map[string]string

	sessions *session.Store
	bridge   *coreBridge
	policy   *tourankicore.BotPolicy
	logger   *zap.Logger
	now      func() time.Time
	newID    func(prefix string) string

	sinkMu sync.RWMutex
	sink   Sink

	turnTimeout     time.Duration
	timeoutStrikes  int
	disconnectGrace time.Duration
	botActionDelay  time.Duration
	afterFunc       func(time.Duration, func()) func()
	closed          atomic.Bool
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
	chat      *chatLog
	gameID    string
	seq       int64
	createdAt time.Time
	expiresAt time.Time
	retired   bool
	startedAt *time.Time
	endedAt   *time.Time

	turnNo, generation                  uint64
	cancelBot                           func()
	uncertain                           bool
	activeSince, deadline, offlineSince time.Time
	remaining                           time.Duration
	legal                               legalCache
	// result 是 Server 侧的对局结论（认输）。
	result *api.RoomResult
	// 终局公开角色；自动决策仅选取行动者自己的视图。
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
	timeouts       int
	lastStrikeTurn uint64
	memory         tourankicore.DecisionMemory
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
	if opts.AfterFunc == nil {
		opts.AfterFunc = afterFunc
	}
	return &Manager{
		rooms:     make(map[string]*room),
		byPlayer:  make(map[string]string),
		sessions:  opts.Sessions,
		bridge:    &coreBridge{core: opts.Core, logger: logger},
		policy:    tourankicore.NewBotPolicy(),
		logger:    logger,
		now:       now,
		newID:     newID,
		afterFunc: opts.AfterFunc,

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
	defer m.deleteGame(m.prunePlayerLocked(hostPlayerID))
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
	created.expiresAt = created.createdAt.Add(roomLifetime)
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
	defer m.deleteGame(m.prunePlayerLocked(playerID))
	var expired string
	defer func() { m.mu.Unlock(); m.deleteGame(expired) }()
	created, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}
	created.mu.Lock()
	defer created.mu.Unlock()
	if created.retired || !m.now().Before(created.expiresAt) {
		expired = m.removeLocked(created, true)
		return nil, errRoomNotFound()
	}
	if other, ok := m.byPlayer[playerID]; ok && other != roomID {
		return nil, api.NewError(api.CodeAlreadyInRoom, "你已经在房间 "+other+" 内")
	}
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
	created, err := m.lockRoom(roomID)
	if err != nil {
		return nil, err
	}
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
		id := m.newID("bot")
		for slices.ContainsFunc(next, func(p member) bool { return p.playerID == id }) {
			id = m.newID("bot")
		}
		next = append(next, member{
			playerID: id,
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
	var gameID string
	defer func() { m.mu.Unlock(); m.deleteGame(gameID) }()
	r, ok := m.rooms[roomID]
	if !ok {
		return nil, errRoomNotFound()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.retired || !m.now().Before(r.expiresAt) {
		gameID = m.removeLocked(r, true)
		return nil, errRoomNotFound()
	}
	i := slices.IndexFunc(r.members, func(p member) bool { return p.playerID == playerID && !p.bot })
	if i < 0 {
		return nil, api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	now := m.now()
	leavingActor := playerID == r.actor()
	if leavingActor && m.turnTimeout > 0 {
		// 在解除成员关系前结算已登记但尚未通知房间的断线或重连。
		m.updatePresence(r, now)
	}
	r.members = slices.Delete(r.members, i, i+1)
	delete(m.byPlayer, playerID)
	nextHost := ""
	for j := range r.members {
		p := &r.members[j]
		if r.phase == api.PhaseWaiting {
			p.seat = j
		}
		if !p.bot && nextHost == "" {
			nextHost = p.playerID
		}
	}
	if r.host == playerID {
		r.host = nextHost
	}
	if nextHost == "" {
		r.members = nil
		snapshot := m.snapshot(r)
		gameID = m.removeLocked(r, false)
		return snapshot, nil
	}
	if leavingActor && r.phase == api.PhaseFinished {
		m.pushConcession(r)
	} else if !m.refreshPresence(r, now) {
		m.pushRoom(r)
	}
	return m.snapshot(r), nil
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
	created, apiErr := m.lockRoom(roomID)
	if apiErr != nil {
		return nil, apiErr
	}
	// 只有 create 明确成功才取得所有权，start 提交之前的任一退出均回滚。
	var rollback string
	defer func() {
		expired := created.retired
		created.mu.Unlock()
		if expired {
			m.reap(created)
		}
		m.deleteGame(rollback)
	}()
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
	rollback = gameID
	if !m.now().Before(created.expiresAt) {
		created.retired = true
		return nil, errRoomNotFound()
	}
	startState, callErr := m.bridge.call(context.Background(), coreRequest{
		Protocol:  api.CoreProtocol,
		RequestID: m.newID("c"),
		GameID:    gameID,
		Action:    json.RawMessage(`{"type":"start"}`),
	})
	startedAt := m.now()
	if !startedAt.Before(created.expiresAt) {
		created.retired = true
		return nil, errRoomNotFound()
	}
	if callErr != nil {
		return nil, api.NewError(api.CodeInternal, "引擎暂时不可用")
	}
	if !startState.ok {
		return nil, startState.err
	}

	created.expiresAt = startedAt.Add(roomLifetime)
	created.gameID = gameID
	rollback = ""
	created.phase = api.PhaseRunning
	created.startedAt = &startedAt
	m.commit(created, startState, true, "")
	snapshot := m.snapshot(created)

	m.logger.Info("room started", zap.String("room_id", roomID), zap.String("game_id", gameID), zap.Int("players", len(created.members)))
	return snapshot, nil
}

// Action 的 response 绑定发起连接，在广播之前入队；路由失败由 Hub 回 error。
func (m *Manager) Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage, reply func(api.ServerMessage) bool) *api.Error {
	r, err := m.lockRoom(roomID)
	if err != nil {
		return err
	}
	defer r.mu.Unlock()
	p, ok := r.memberOf(playerID)
	if !ok || p.bot {
		return api.NewError(api.CodeNotInRoom, "你不在该房间内")
	}
	if ctx.Err() != nil {
		return nil
	}
	if r.phase != api.PhaseRunning || r.result != nil {
		reply(responseMessage(requestID, false, api.NewError(api.CodeForbidden, "对局不在进行中")))
		return nil
	}
	if r.uncertain || m.closed.Load() {
		reply(responseMessage(requestID, false, api.NewError(api.CodeInternal, "对局暂不可用")))
		return nil
	}
	m.applyLocked(ctx, r, playerID, requestID, action, reply)
	return nil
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
	created, apiErr := m.lockRoom(roomID)
	if apiErr != nil {
		return nil, apiErr
	}
	defer created.mu.Unlock()
	return m.stateLocked(created, playerID, sinceSeq)
}

func (m *Manager) stateLocked(created *room, playerID string, sinceSeq *int64) (*api.RoomState, *api.Error) {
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
	since := created.seq
	if sinceSeq != nil {
		since = *sinceSeq
	}
	result, err := m.query(created, viewer, since)
	if err != nil {
		return nil, err
	}

	// 房间因 Core 胜负或 Server 认输进入终局后，所有角色卡都成为公开信息。
	publicState := result.state
	legalActions := legalActionsEmpty
	waitingFor := ""
	if created.phase == api.PhaseFinished {
		publicState = revealAllRoles(publicState, result.views)
	} else {
		legalActions = m.legalActionsFor(created, playerID)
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
	created, apiErr := m.lockRoom(roomID)
	if apiErr != nil {
		return nil, apiErr
	}
	defer created.mu.Unlock()
	return m.snapshot(created), nil
}

// List 返回大厅可见的房间（waiting 且 is_public），按创建时间升序。
func (m *Manager) List() []*api.Room {
	candidates := m.roomPointers()

	listed := make([]*api.Room, 0, len(candidates))
	for _, created := range candidates {
		if !m.lockLive(created, time.Time{}) {
			continue
		}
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
	r, _ := m.lockMember(playerID)
	if r == nil {
		return "", false
	}
	defer r.mu.Unlock()
	return r.id, true
}

// lockMember 读完成员索引后仍须在房间锁内复核，防止期间离席。成功时调用方释放 r.mu。
func (m *Manager) lockMember(playerID string) (*room, *member) {
	m.mu.Lock()
	r := m.rooms[m.byPlayer[playerID]]
	m.mu.Unlock()
	if r == nil || !m.lockLive(r, time.Time{}) {
		return nil, nil
	}
	p, ok := r.memberOf(playerID)
	if !ok || p.bot {
		r.mu.Unlock()
		return nil, nil
	}
	return r, p
}

// PresenceChanged 在玩家上下线后广播房间快照。
//
// 注意事项：由 WebSocket hub 在连接建立 / 断开时调用；玩家不在房间时静默返回。
func (m *Manager) PresenceChanged(playerID string) {
	created, _ := m.lockMember(playerID)
	if created == nil {
		return
	}
	defer created.mu.Unlock()
	if playerID != created.actor() || !m.refreshPresence(created, m.now()) {
		m.pushRoom(created)
	}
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
		ExpiresAt:    created.expiresAt,
		Seeded:       created.seed != nil,
		StartedAt:    created.startedAt,
		FinishedAt:   created.endedAt,
		TurnPlayer:   created.actor(),
		Result:       created.result,
	}
	// 回合时限只在「进行中、未认输、行动者仍在本房间且在线」时给出。
	_, turnSeated := created.memberOf(snapshot.TurnPlayer)
	turnOnline := turnSeated && (m.sessions == nil || m.sessions.IsOnline(snapshot.TurnPlayer))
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
	for _, existing := range created.members {
		if existing.bot {
			continue
		}
		messages := messagesFor(result, existing.playerID)
		for index := range messages {
			if messages[index].Type != api.MsgState {
				continue
			}
			if terminal {
				messages[index].LegalActions = legalActionsEmpty
			} else {
				messages[index].LegalActions = m.legalActionsFor(created, existing.playerID)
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

// seatOf 返回成员席位；调用方必须持有 created.mu。
func (created *room) seatOf(playerID string) (int, bool) {
	for _, existing := range created.members {
		if existing.playerID == playerID {
			return existing.seat, true
		}
	}
	return 0, false
}

// responseMessage 构造一条对某次 action 或 chat 的应答。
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
	created, err := m.lockRoom(roomID)
	if err != nil {
		return nil, err
	}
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

// concede 以「认输」结束房间。
//
// 注意事项：这是 Server 侧的结论（原因与认输者记在 Room.Result 上）；Core 的
// state.result 保持原样，规则意义上的胜负仍由 Core 给出。房间进入 finished 后
// 不再接受行动，也不再计时。
func (m *Manager) concede(created *room, playerID, cause string) {
	if !m.lockLive(created, time.Time{}) {
		return
	}
	defer created.mu.Unlock()
	if created.result != nil || created.phase != api.PhaseRunning {
		return
	}
	created.concede(playerID, cause, m.now())
	m.pushConcession(created)
}

func (m *Manager) pushConcession(created *room) {
	m.pushRoom(created)
	if created.lastOutcome.ok {
		final := created.lastOutcome
		final.finished = true
		final.events = nil
		m.pushOutcome(created, final)
	}
	m.logger.Info("room conceded",
		zap.String("room_id", created.id), zap.String("player_id", created.result.Conceder), zap.String("cause", created.result.Cause))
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
