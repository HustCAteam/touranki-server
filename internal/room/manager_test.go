package room

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	tourankicore "touranki-core"

	"touranki-server/internal/api"
	"touranki-server/internal/session"
)

// deliveredMessage 是一次投递的原始记录（含 JSON 原文，便于做「有没有泄漏」断言）。
type deliveredMessage struct {
	playerID string
	raw      string
	message  api.ServerMessage
}

// captureSink 是测试用的投递出口：只记录，不阻塞（符合 Sink 契约）。
type captureSink struct {
	mu       sync.Mutex
	messages []deliveredMessage
	expired  []string
}

func (s *captureSink) Expire(playerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expired = append(s.expired, playerID)
}

func (s *captureSink) Deliver(playerID string, message api.ServerMessage) {
	encoded, err := json.Marshal(message)
	if err != nil {
		panic("capture sink: marshal message: " + err.Error())
	}
	s.mu.Lock()
	s.messages = append(s.messages, deliveredMessage{playerID: playerID, raw: string(encoded), message: message})
	s.mu.Unlock()
}

func (s *captureSink) reply(id string) func(api.ServerMessage) bool {
	return func(msg api.ServerMessage) bool { s.Deliver(id, msg); return true }
}

func (s *captureSink) window() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.messages)
}

func (s *captureSink) since(mark int) []deliveredMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]deliveredMessage(nil), s.messages[mark:]...)
}

func (s *captureSink) forPlayer(mark int, playerID string) []deliveredMessage {
	collected := make([]deliveredMessage, 0, 4)
	for _, message := range s.since(mark) {
		if message.playerID == playerID {
			collected = append(collected, message)
		}
	}
	return collected
}

// fixture 是一局真实 Core + 真房间管理器的测试夹具。
type fixture struct {
	manager  *Manager
	sink     *captureSink
	sessions *session.Store
	players  []session.Session
	roomID   string
	clock    *testClock
}

// testClock 是可推进的时钟：回合计时的测试直接喂时间，不 sleep。
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

// tick 推进时钟并驱动一次计时器。
func (f *fixture) tick(d time.Duration) {
	now := f.clock.Advance(d)
	f.manager.Tick(now)
}

// room 返回房间快照。
func (f *fixture) room(t *testing.T) *api.Room {
	t.Helper()
	snapshot, apiErr := f.manager.Snapshot(f.roomID)
	if apiErr != nil {
		t.Fatalf("snapshot: %v", apiErr)
	}
	return snapshot
}

// stateDeliveries 返回自 mark 起投递给某玩家的 state 消息数量（用于观察「是否发生了代打」）。
func (f *fixture) stateDeliveries(mark int, playerID string) int {
	count := 0
	for _, delivered := range f.sink.forPlayer(mark, playerID) {
		if delivered.message.Type == api.MsgState {
			count++
		}
	}
	return count
}

func newFixture(t *testing.T, playerCount int, ruleset string) *fixture {
	t.Helper()
	clock := newTestClock()
	sessions := session.NewStoreWithClock(clock.Now)
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	counter := 0
	manager := New(Options{
		Sessions: sessions,
		Core:     engine,
		Logger:   zap.NewNop(),
		Now:      clock.Now,
		NewID: func(prefix string) string {
			counter++
			return prefix + "-t" + strconv.Itoa(counter)
		},
	})
	sink := &captureSink{}
	manager.SetSink(sink)

	players := make([]session.Session, 0, playerCount)
	for index := range playerCount {
		created, err := sessions.Create("玩家" + strconv.Itoa(index+1))
		if err != nil {
			t.Fatalf("create session %d: %v", index, err)
		}
		players = append(players, created)
	}
	seed := int64(1)
	created, apiErr := manager.Create(players[0].PlayerID, "测试房", playerCount, true, json.RawMessage(ruleset), &seed)
	if apiErr != nil {
		t.Fatalf("create room: %v", apiErr)
	}
	for _, player := range players[1:] {
		if _, apiErr := manager.Join(created.RoomID, player.PlayerID); apiErr != nil {
			t.Fatalf("join %s: %v", player.PlayerID, apiErr)
		}
	}
	// 全员准备：房主开局要求所有人就绪（OPEN-10 的准备流程）。
	for _, player := range players {
		if _, apiErr := manager.Ready(created.RoomID, player.PlayerID, true); apiErr != nil {
			t.Fatalf("ready %s: %v", player.PlayerID, apiErr)
		}
		// 夹具默认全员在线：真实流程里玩家通过 WebSocket 上线（hub 会置位）。
		sessions.SetOnline(player.PlayerID, true)
	}
	return &fixture{manager: manager, sink: sink, sessions: sessions, players: players, roomID: created.RoomID, clock: clock}
}

// roleCards 读取「每位玩家在开局后收到的角色卡 id」，顺带校验每人恰好收到一张。
func (f *fixture) roleCards(t *testing.T, mark int) map[string]string {
	t.Helper()
	dealt := make(map[string]string, len(f.players))
	for _, player := range f.players {
		for _, delivered := range f.sink.forPlayer(mark, player.PlayerID) {
			if delivered.message.Type != api.MsgState {
				continue
			}
			// private 就是 Core 视图里的 private 部分（docs/server.md）。
			var view struct {
				RoleCard struct {
					ID string `json:"id"`
				} `json:"role_card"`
			}
			if err := json.Unmarshal(delivered.message.Private, &view); err != nil {
				t.Fatalf("decode private view of %s: %v", player.PlayerID, err)
			}
			if view.RoleCard.ID != "" {
				dealt[player.PlayerID] = view.RoleCard.ID
			}
		}
	}
	return dealt
}

// TestStartKeepsRoleCardsPrivate 断言开局发牌时，每个人的角色卡只发给他本人（docs/server.md）。
func TestStartKeepsRoleCardsPrivate(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	mark := f.sink.window()
	if _, apiErr := f.manager.Start(f.roomID, f.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}

	dealt := f.roleCards(t, mark)
	if len(dealt) != len(f.players) {
		t.Fatalf("expected every player to receive exactly one role card, got %v", dealt)
	}
	unique := make(map[string]string, len(dealt))
	for playerID, role := range dealt {
		if other, clash := unique[role]; clash {
			t.Fatalf("role %s dealt to both %s and %s", role, playerID, other)
		}
		unique[role] = playerID
	}

	for _, viewer := range f.players {
		for _, other := range f.players {
			if other.PlayerID == viewer.PlayerID {
				continue
			}
			secret := `"` + dealt[other.PlayerID] + `"`
			for _, delivered := range f.sink.forPlayer(mark, viewer.PlayerID) {
				if strings.Contains(delivered.raw, secret) {
					t.Errorf("player %s received %s's role card (%s) in a %s message",
						viewer.PlayerID, other.PlayerID, dealt[other.PlayerID], delivered.message.Type)
				}
			}
		}
	}

	for _, player := range f.players {
		found := false
		for _, delivered := range f.sink.forPlayer(mark, player.PlayerID) {
			if delivered.message.Type == api.MsgRoom && delivered.message.Room != nil && delivered.message.Room.Phase == api.PhaseRunning {
				found = true
			}
		}
		if !found {
			t.Errorf("player %s did not receive the running room snapshot", player.PlayerID)
		}
	}
}

// TestActionDistributionInvariants 用真实 Core 走完若干回合，逐步校验分发不变式：
// 1) pending 只到达它的归属者；2) 任何人的角色卡只出现在他自己的消息里；
// 3) 发起人的 response 先于该操作引起的 state。
func TestActionDistributionInvariants(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	startMark := f.sink.window()
	if _, apiErr := f.manager.Start(f.roomID, f.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}
	dealt := f.roleCards(t, startMark)
	if len(dealt) != 3 {
		t.Fatalf("setup did not deal role cards: %v", dealt)
	}

	sawPending := false
	for step := range 120 {
		actor, action, finished := f.nextAction(t)
		if finished {
			break
		}
		requestID := "c-" + strconv.Itoa(step)
		mark := f.sink.window()
		if apiErr := f.manager.Action(context.Background(), f.roomID, actor, requestID, action, f.sink.reply(actor)); apiErr != nil {
			t.Fatalf("action %d (%s): %v", step, actor, apiErr)
		}
		delivered := f.sink.since(mark)

		for _, message := range delivered {
			if message.message.Type == api.MsgState && message.message.Pending != nil {
				sawPending = true
				var prompt struct {
					Player string `json:"player"`
				}
				if err := json.Unmarshal(message.message.Pending, &prompt); err != nil {
					t.Fatalf("decode pending: %v", err)
				}
				if prompt.Player != message.playerID {
					t.Errorf("step %d: pending for %s delivered to %s", step, prompt.Player, message.playerID)
				}
			}
			for owner, role := range dealt {
				if owner == message.playerID {
					continue
				}
				if strings.Contains(message.raw, `"`+role+`"`) {
					t.Errorf("step %d: %s received %s's role card in a %s message", step, message.playerID, owner, message.message.Type)
				}
			}
		}

		actorMessages := f.sink.forPlayer(mark, actor)
		if len(actorMessages) == 0 || actorMessages[0].message.Type != api.MsgResponse {
			t.Errorf("step %d: actor's response was not delivered first, got %s", step, firstTypes(actorMessages))
		}
		for _, message := range actorMessages {
			if message.message.Type == api.MsgResponse && message.message.RequestID != requestID {
				t.Errorf("step %d: response carries request id %q, want %q", step, message.message.RequestID, requestID)
			}
		}
	}
	if !sawPending {
		t.Log("本次种子未触发 choose_place 提示；pending 不变式在已发生的消息上仍然通过了检查")
	}
}

// nextAction 依据 Core 给出的视角决定下一步动作，模拟一个「只会走合法步」的客户端。
func (f *fixture) nextAction(t *testing.T) (actor string, action json.RawMessage, finished bool) {
	t.Helper()
	for _, player := range f.players {
		view, apiErr := f.manager.State(f.roomID, player.PlayerID, nil)
		if apiErr != nil {
			t.Fatalf("state for %s: %v", player.PlayerID, apiErr)
		}
		var state struct {
			Phase string `json:"phase"`
			Turn  struct {
				Player string `json:"player"`
				Step   string `json:"step"`
			} `json:"turn"`
		}
		if err := json.Unmarshal(view.State, &state); err != nil {
			t.Fatalf("decode state: %v", err)
		}
		if state.Phase == "finished" {
			return "", nil, true
		}
		if view.Pending != nil {
			var prompt struct {
				PromptID string `json:"prompt_id"`
				Options  []struct {
					Value any `json:"value"`
				} `json:"options"`
			}
			if err := json.Unmarshal(view.Pending, &prompt); err != nil {
				t.Fatalf("decode pending: %v", err)
			}
			if len(prompt.Options) == 0 {
				t.Fatalf("pending without options: %s", string(view.Pending))
			}
			payload, err := json.Marshal(map[string]any{"type": "respond", "prompt_id": prompt.PromptID, "value": prompt.Options[0].Value})
			if err != nil {
				t.Fatalf("marshal respond: %v", err)
			}
			return player.PlayerID, payload, false
		}
		if state.Turn.Player != player.PlayerID {
			continue
		}
		if state.Turn.Step == "move" {
			return player.PlayerID, json.RawMessage(`{"type":"move","mode":"dice"}`), false
		}
		return player.PlayerID, json.RawMessage(`{"type":"pass"}`), false
	}
	t.Fatalf("no player is able to act; state did not converge")
	return "", nil, true
}

func firstTypes(messages []deliveredMessage) string {
	types := make([]string, 0, len(messages))
	for _, message := range messages {
		types = append(types, message.message.Type)
	}
	return strings.Join(types, ",")
}

// TestLifecycleGuards 覆盖房间生命周期的拒绝路径。
func TestLifecycleGuards(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	first, second, third := f.players[0].PlayerID, f.players[1].PlayerID, f.players[2].PlayerID

	if _, apiErr := f.manager.Create(first, "第二间", 3, true, nil, nil); apiErr == nil || apiErr.Code != api.CodeAlreadyInRoom {
		t.Errorf("creating a second room for the same player: got %v, want ALREADY_IN_ROOM", apiErr)
	}
	outsider, err := f.sessions.Create("外人")
	if err != nil {
		t.Fatalf("create outsider session: %v", err)
	}
	if _, apiErr := f.manager.Join(f.roomID, outsider.PlayerID); apiErr == nil || apiErr.Code != api.CodeRoomFull {
		t.Errorf("joining a full room: got %v, want ROOM_FULL", apiErr)
	}
	if _, apiErr := f.manager.Start(f.roomID, second); apiErr == nil || apiErr.Code != api.CodeNotHost {
		t.Errorf("start by non-host: got %v, want NOT_HOST", apiErr)
	}
	if _, apiErr := f.manager.Leave(f.roomID, outsider.PlayerID); apiErr == nil || apiErr.Code != api.CodeNotInRoom {
		t.Errorf("leave by outsider: got %v, want NOT_IN_ROOM", apiErr)
	}
	if _, apiErr := f.manager.State(f.roomID, outsider.PlayerID, nil); apiErr == nil || apiErr.Code != api.CodeForbidden {
		t.Errorf("state by outsider: got %v, want FORBIDDEN", apiErr)
	}

	// 房主离开：席位重排，房主转交，成员名单更新。
	snapshot, apiErr := f.manager.Leave(f.roomID, first)
	if apiErr != nil {
		t.Fatalf("host leave: %v", apiErr)
	}
	if snapshot.HostPlayerID != second {
		t.Errorf("host should transfer to the lowest remaining seat, got %s", snapshot.HostPlayerID)
	}
	if len(snapshot.Players) != 2 || snapshot.Players[0].Seat != 0 || snapshot.Players[1].Seat != 1 {
		t.Errorf("seats were not resequenced after leave: %+v", snapshot.Players)
	}
	if _, inRoom := f.manager.RoomOf(first); inRoom {
		t.Error("player who left is still mapped to the room")
	}

	// 人数不足时不能开局。
	if _, apiErr := f.manager.Start(f.roomID, second); apiErr == nil || apiErr.Code != api.CodeBadMessage {
		t.Errorf("start with 2 players: got %v, want BAD_MESSAGE", apiErr)
	}

	// 所有人离开后房间消失。
	if _, apiErr := f.manager.Leave(f.roomID, second); apiErr != nil {
		t.Fatalf("second leave: %v", apiErr)
	}
	if _, apiErr := f.manager.Leave(f.roomID, third); apiErr != nil {
		t.Fatalf("third leave: %v", apiErr)
	}
	if _, apiErr := f.manager.Snapshot(f.roomID); apiErr == nil || apiErr.Code != api.CodeRoomNotFound {
		t.Errorf("room should be gone after everyone left, got %v", apiErr)
	}
}

func TestLeaveRunningRoomDetachesMembershipAndAllowsCreate(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	if _, apiErr := f.manager.Start(f.roomID, f.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}
	leaver := f.players[1].PlayerID

	oldRoom, apiErr := f.manager.Leave(f.roomID, leaver)
	if apiErr != nil {
		t.Fatalf("leave running room: %v", apiErr)
	}
	if _, inRoom := f.manager.RoomOf(leaver); inRoom {
		t.Fatal("player who left a running room is still mapped to it")
	}
	for _, player := range oldRoom.Players {
		if player.PlayerID == leaver {
			t.Errorf("room snapshot retained the departed member: %+v", player)
		}
	}
	if _, apiErr := f.manager.State(f.roomID, leaver, nil); apiErr == nil || apiErr.Code != api.CodeForbidden {
		t.Errorf("departed player can still query old room: %v", apiErr)
	}
	mark := f.sink.window()
	f.manager.PresenceChanged(leaver) // 旧连接在离席后上线/下线，不得重新订阅旧房间。
	f.manager.PresenceChanged(f.players[0].PlayerID)
	if messages := f.sink.forPlayer(mark, leaver); len(messages) != 0 {
		t.Errorf("departed player received old-room updates: %+v", messages)
	}

	created, apiErr := f.manager.Create(leaver, "离席后的新房", 3, true, json.RawMessage(`{"mode":"basic"}`), nil)
	if apiErr != nil {
		t.Fatalf("create after leaving running room: %v", apiErr)
	}
	if created.RoomID == f.roomID {
		t.Fatalf("new room reused old id %q", created.RoomID)
	}
	if roomID, ok := f.manager.RoomOf(leaver); !ok || roomID != created.RoomID {
		t.Errorf("RoomOf = %q, %v; want new room %q", roomID, ok, created.RoomID)
	}
	if _, apiErr := f.manager.Leave(created.RoomID, leaver); apiErr != nil {
		t.Fatalf("leave new waiting room: %v", apiErr)
	}
	host, err := f.sessions.Create("另一房主")
	if err != nil {
		t.Fatalf("create other host session: %v", err)
	}
	other, apiErr := f.manager.Create(host.PlayerID, "第三间房", 3, true, nil, nil)
	if apiErr != nil {
		t.Fatalf("create other room: %v", apiErr)
	}
	if _, apiErr := f.manager.Join(other.RoomID, leaver); apiErr != nil {
		t.Fatalf("join after leave: %v", apiErr)
	}
	if roomID, ok := f.manager.RoomOf(leaver); !ok || roomID != other.RoomID {
		t.Errorf("reconnection room = %q, %v; want %q", roomID, ok, other.RoomID)
	}
	if _, apiErr := f.manager.State(f.roomID, leaver, nil); apiErr == nil || apiErr.Code != api.CodeForbidden {
		t.Errorf("old room accessible after joining another: %v", apiErr)
	}
}

func TestConcessionPublishesFullRosterAndTerminalStateSurvivesReconnect(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	startMark := f.sink.window()
	if _, apiErr := f.manager.Start(f.roomID, f.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}
	dealt := f.roleCards(t, startMark)
	if len(dealt) != len(f.players) {
		t.Fatalf("missing dealt roles: %v", dealt)
	}
	before, apiErr := f.manager.State(f.roomID, f.players[0].PlayerID, nil)
	if apiErr != nil {
		t.Fatalf("running state: %v", apiErr)
	}
	for playerID, roleID := range dealt {
		if playerID != f.players[0].PlayerID && strings.Contains(string(before.State), `"`+roleID+`"`) {
			t.Fatalf("running public state leaked %s's role: %s", playerID, before.State)
		}
	}

	checkRoster := func(state json.RawMessage) {
		t.Helper()
		var public struct {
			Players []struct {
				ID       string `json:"id"`
				Revealed bool   `json:"revealed"`
				Role     *struct {
					ID   string `json:"id"`
					Name string `json:"name"`
					Camp string `json:"camp"`
				} `json:"role"`
				HP int `json:"hp"`
			} `json:"players"`
		}
		if err := json.Unmarshal(state, &public); err != nil {
			t.Fatalf("decode settlement: %v", err)
		}
		if len(public.Players) != len(dealt) || strings.Contains(string(state), `"win_condition"`) {
			t.Fatalf("settlement omitted players or leaked private data: %s", state)
		}
		for _, player := range public.Players {
			if !player.Revealed || player.Role == nil || player.Role.ID != dealt[player.ID] ||
				player.Role.Name == "" || player.Role.Camp == "" || player.HP <= 0 {
				t.Errorf("settlement role for %s: %+v, want %s", player.ID, player, dealt[player.ID])
			}
		}
	}

	mark := f.sink.window()
	created, apiErr := f.manager.lookup(f.roomID)
	if apiErr != nil {
		t.Fatalf("lookup room: %v", apiErr)
	}
	f.manager.concede(created, f.players[0].PlayerID, "disconnect")
	for _, viewer := range f.players {
		var pushed bool
		for _, delivered := range f.sink.forPlayer(mark, viewer.PlayerID) {
			if delivered.message.Type == api.MsgState {
				checkRoster(delivered.message.State)
				pushed = true
			}
		}
		if !pushed {
			t.Errorf("no terminal state pushed to %s", viewer.PlayerID)
		}
		f.manager.PresenceChanged(viewer.PlayerID)
		reconnected, apiErr := f.manager.State(f.roomID, viewer.PlayerID, nil)
		if apiErr != nil {
			t.Fatalf("terminal state for %s: %v", viewer.PlayerID, apiErr)
		}
		checkRoster(reconnected.State)
	}
}

// panickingEngine 是一个必定 panic 的假引擎，用于验证调用边界的兜底。
//
// 回归背景：Core 是进程内库调用，一次 panic 会带走整个 Server；桥接层必须 recover
// 并转成错误（Core 侧确实出现过空指针 panic：create 缺 ruleset，现已修复，但兜底不能少）。
type panickingEngine struct{}

func (panickingEngine) DeleteGame(context.Context, string) error { panic("core boom") }

func (panickingEngine) HandlePlayer(context.Context, []byte) ([]byte, error) { panic("core boom") }

func (panickingEngine) Handle(context.Context, []byte) ([]byte, error) {
	panic("core boom")
}

func (panickingEngine) LegalActions(string, string) ([]tourankicore.LegalAction, error) {
	panic("core boom")
}

// TestCorePanicIsContained 覆盖进程内 Core 发生 panic 时的兜底：Server 必须活着。
func TestCorePanicIsContained(t *testing.T) {
	bridge := &coreBridge{core: panickingEngine{}, logger: zap.NewNop()}
	if _, err := bridge.handle(context.Background(), []byte(`{"protocol":1}`), false); err == nil {
		t.Fatal("expected the bridge to contain the core panic and return an error")
	}
	// 合法动作枚举同样要兜住 panic，并且照样给出可下发的空数组（前端不需要处理 null）。
	m := New(Options{Core: panickingEngine{}})
	actions := m.legalActionsFor(&room{gameID: "g-1", phase: api.PhaseRunning, lastOutcome: outcome{turnPlayer: "p-1"}}, "p-1")
	if string(actions) != "[]" {
		t.Errorf("legal actions = %s, want []", actions)
	}
}

// TestCreateWithoutRulesetIsAccepted 覆盖 Core 侧修复后的行为：缺 ruleset 的 create 是合法请求。
//
// 注意事项：Server 自己也会把空 ruleset 补齐为 {}（见 cards/room 的 Start），这里验证的是
// 「即使原样透传，Core 也不会崩」——即服务端不再需要靠 recover 才能活下来。
func TestCreateWithoutRulesetIsAccepted(t *testing.T) {
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	bridge := &coreBridge{core: engine, logger: zap.NewNop()}
	payload := json.RawMessage(`{"protocol":1,"request_id":"r-1","game_id":"g-no-ruleset","action":{"type":"create","players":[{"id":"p-1","name":"A"},{"id":"p-2","name":"B"},{"id":"p-3","name":"C"}],"seed":7}}`)
	raw, err := bridge.handle(context.Background(), payload, false)
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	var response struct {
		OK    bool `json:"ok"`
		State struct {
			Mode string `json:"mode"`
		} `json:"state"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !response.OK || response.State.Mode != "basic" {
		t.Fatalf("response = %s, want ok with mode basic", raw)
	}
}

// TestActionRequiresRunningGame 断言开局前与结束后不会把请求打进 Core。
func TestActionRequiresRunningGame(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	mark := f.sink.window()
	if apiErr := f.manager.Action(context.Background(), f.roomID, f.players[0].PlayerID, "c-1", json.RawMessage(`{"type":"move","mode":"dice"}`), f.sink.reply(f.players[0].PlayerID)); apiErr != nil {
		t.Fatalf("action before start returned a routing error: %v", apiErr)
	}
	delivered := f.sink.forPlayer(mark, f.players[0].PlayerID)
	if len(delivered) != 1 || delivered[0].message.Type != api.MsgResponse || delivered[0].message.OK == nil || *delivered[0].message.OK {
		t.Fatalf("expected a single failed response, got %s", firstTypes(delivered))
	}
	if delivered[0].message.Error == nil || delivered[0].message.Error.Code != api.CodeForbidden {
		t.Errorf("unexpected error payload: %+v", delivered[0].message.Error)
	}
}

// TestReadyGatesStart 覆盖准备流程：全员就绪前房主不能开局。
func TestReadyGatesStart(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	first, second := f.players[0].PlayerID, f.players[1].PlayerID

	// 非成员不能准备。
	outsider, err := f.sessions.Create("外人")
	if err != nil {
		t.Fatalf("create outsider: %v", err)
	}
	if _, apiErr := f.manager.Ready(f.roomID, outsider.PlayerID, true); apiErr == nil || apiErr.Code != api.CodeNotInRoom {
		t.Errorf("ready by outsider: got %v, want NOT_IN_ROOM", apiErr)
	}
	if _, apiErr := f.manager.Ready(f.roomID, second, false); apiErr != nil {
		t.Fatalf("ready off: %v", apiErr)
	}
	if _, apiErr := f.manager.Start(f.roomID, first); apiErr == nil || apiErr.Code != api.CodeRoomNotReady {
		t.Fatalf("start with an unready player: got %v, want ROOM_NOT_READY", apiErr)
	}
	if _, apiErr := f.manager.Ready(f.roomID, second, true); apiErr != nil {
		t.Fatalf("ready on: %v", apiErr)
	}
	if _, apiErr := f.manager.Start(f.roomID, first); apiErr != nil {
		t.Fatalf("start after everyone ready: %v", apiErr)
	}
	// 开局后再改准备：拒绝。
	if _, apiErr := f.manager.Ready(f.roomID, second, false); apiErr == nil || apiErr.Code != api.CodeRoomStarted {
		t.Errorf("ready after start: got %v, want ROOM_STARTED", apiErr)
	}
}

// TestTurnTimerAutoPlaysAndConcedes 覆盖回合计时：超时代打合法动作、连续超时按人累计后认输。
// newTimerFixture 构造一个 30 秒回合时限的房间夹具（可控时钟、全员在线、全员已准备）。
func newTimerFixture(t *testing.T, strikes int) *fixture {
	t.Helper()
	clock := newTestClock()
	sessions := session.NewStoreWithClock(clock.Now)
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	counter := 0
	manager := New(Options{
		Sessions:       sessions,
		Core:           engine,
		Logger:         zap.NewNop(),
		Now:            clock.Now,
		TurnTimeout:    30 * time.Second,
		TimeoutStrikes: strikes,
		NewID: func(prefix string) string {
			counter++
			return prefix + "-t" + strconv.Itoa(counter)
		},
	})
	sink := &captureSink{}
	manager.SetSink(sink)

	players := make([]session.Session, 0, 3)
	for index := range 3 {
		created, err := sessions.Create("玩家" + strconv.Itoa(index+1))
		if err != nil {
			t.Fatalf("create session: %v", err)
		}
		sessions.SetOnline(created.PlayerID, true)
		players = append(players, created)
	}
	seed := int64(1)
	created, apiErr := manager.Create(players[0].PlayerID, "计时房", 3, true, json.RawMessage(`{"mode":"basic"}`), &seed)
	if apiErr != nil {
		t.Fatalf("create room: %v", apiErr)
	}
	for _, player := range players[1:] {
		if _, apiErr := manager.Join(created.RoomID, player.PlayerID); apiErr != nil {
			t.Fatalf("join: %v", apiErr)
		}
	}
	for _, player := range players {
		if _, apiErr := manager.Ready(created.RoomID, player.PlayerID, true); apiErr != nil {
			t.Fatalf("ready: %v", apiErr)
		}
	}
	if _, apiErr := manager.Start(created.RoomID, players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}
	return &fixture{manager: manager, sink: sink, sessions: sessions, players: players, roomID: created.RoomID, clock: clock}
}

// turnOwner 返回当前行动者（房间快照里的 turn_player）。
func (f *fixture) turnOwner(t *testing.T) string {
	t.Helper()
	actor := f.room(t).TurnPlayer
	if actor == "" {
		t.Fatal("进行中应给出当前行动者")
	}
	return actor
}

// playStep 让行动者自己走一步（超时计数应随之清零）。
func (f *fixture) playStep(t *testing.T, playerID string) {
	t.Helper()
	state, apiErr := f.manager.State(f.roomID, playerID, nil)
	if apiErr != nil {
		t.Fatalf("state: %v", apiErr)
	}
	var view struct {
		Turn struct {
			Step string `json:"step"`
		} `json:"turn"`
	}
	if err := json.Unmarshal(state.State, &view); err != nil {
		t.Fatalf("decode state: %v", err)
	}
	action := json.RawMessage(`{"type":"pass"}`)
	if view.Turn.Step == "move" {
		action = json.RawMessage(`{"type":"move","mode":"dice"}`)
	}
	// 有待处理选择时不能 pass，回应第一个选项（与超时代打的策略一致）。
	if state.Pending != nil {
		var prompt struct {
			PromptID string `json:"prompt_id"`
			Options  []struct {
				Value json.RawMessage `json:"value"`
			} `json:"options"`
		}
		if err := json.Unmarshal(state.Pending, &prompt); err != nil || prompt.PromptID == "" || len(prompt.Options) == 0 {
			t.Fatalf("decode pending: %v (%s)", err, state.Pending)
		}
		payload, err := json.Marshal(map[string]any{"type": "respond", "prompt_id": prompt.PromptID, "value": prompt.Options[0].Value})
		if err != nil {
			t.Fatalf("marshal respond: %v", err)
		}
		action = payload
	}
	if apiErr := f.manager.Action(context.Background(), f.roomID, playerID, "c-human", action, f.sink.reply(playerID)); apiErr != nil {
		t.Fatalf("human action in step %q: %v", view.Turn.Step, apiErr)
	}
}

// playTurn 让该玩家走完自己的整个回合（不推进时钟，因此不会触发超时）。
func (f *fixture) playTurn(t *testing.T, playerID string) {
	t.Helper()
	for step := 0; step < 10; step++ {
		if f.room(t).Result != nil || f.turnOwner(t) != playerID {
			return
		}
		f.playStep(t, playerID)
	}
	t.Fatalf("玩家 %s 的回合没有在 10 步内结束", playerID)
}

func TestTurnTimerAutoPlaysAndConcedes(t *testing.T) {
	t.Run("时限未到不代打", func(t *testing.T) {
		f := newTimerFixture(t, 2)
		mark := f.sink.window()
		f.tick(10 * time.Second)
		if got := f.stateDeliveries(mark, f.players[0].PlayerID); got != 0 {
			t.Errorf("时限未到却投递了 %d 条 state", got)
		}
		if deadline := f.room(t).TurnDeadline; deadline == nil {
			t.Error("进行中应给出回合时限")
		}
	})

	t.Run("超时代打并重新计时", func(t *testing.T) {
		f := newTimerFixture(t, 2)
		mark := f.sink.window()
		f.tick(31 * time.Second)
		if got := f.stateDeliveries(mark, f.players[0].PlayerID); got == 0 {
			t.Error("超时后应代打一步（投递新的 state）")
		}
		if f.room(t).Result != nil {
			t.Fatal("第一次超时不该认输")
		}
	})

	t.Run("连续超时达到阈值后认输", func(t *testing.T) {
		f := newTimerFixture(t, 2)
		f.tick(31 * time.Second)
		if f.room(t).Result != nil {
			t.Fatal("第一次超时不该认输（阈值 2）")
		}
		for step := 0; step < 30 && f.room(t).Result == nil; step++ {
			f.tick(31 * time.Second)
		}
		result := f.room(t).Result
		if result == nil {
			t.Fatal("连续超时达到阈值后应判认输")
		}
		if result.Reason != "conceded" || result.Cause != "timeout" {
			t.Errorf("result = %+v, want conceded/timeout", result)
		}
		if result.Conceder == "" {
			t.Error("认输者不该为空")
		}
		settlement, apiErr := f.manager.State(f.roomID, f.players[0].PlayerID, nil)
		if apiErr != nil {
			t.Fatalf("settlement state: %v", apiErr)
		}
		var public struct {
			Players []struct {
				Revealed bool            `json:"revealed"`
				Role     json.RawMessage `json:"role"`
			} `json:"players"`
		}
		if err := json.Unmarshal(settlement.State, &public); err != nil {
			t.Fatalf("decode settlement state: %v", err)
		}
		if len(public.Players) != len(f.players) {
			t.Fatalf("settlement players = %d, want %d", len(public.Players), len(f.players))
		}
		for index, player := range public.Players {
			if !player.Revealed || len(player.Role) == 0 || string(player.Role) == "null" {
				t.Errorf("settlement player %d role is not revealed: %+v", index, player)
			}
		}
		if string(settlement.LegalActions) != "[]" {
			t.Errorf("settlement legal_actions = %s, want []", settlement.LegalActions)
		}
	})

	t.Run("阈值未到不认输", func(t *testing.T) {
		f := newTimerFixture(t, 99)
		for step := 0; step < 30; step++ {
			f.tick(31 * time.Second)
		}
		if result := f.room(t).Result; result != nil {
			t.Fatalf("阈值 99 时不该认输，实际 %+v", result)
		}
	})
}

// TestTurnTimerPausesForOfflineActor 覆盖掉线宽限：行动者掉线时暂停计时，宽限用完按认输处理。
func TestTurnTimerPausesForOfflineActor(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	if _, apiErr := f.manager.Start(f.roomID, f.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}
	actor := f.room(t).TurnPlayer
	if actor == "" {
		t.Fatal("开局后应给出当前行动者")
	}
	f.sessions.SetOnline(actor, false) // 行动者掉线

	mark := f.sink.window()
	f.tick(31 * time.Second) // 超过回合时限
	if got := f.stateDeliveries(mark, actor); got != 0 {
		t.Errorf("掉线期间不该代打，实际投递 %d 条 state", got)
	}
	if deadline := f.room(t).TurnDeadline; deadline != nil {
		t.Error("行动者掉线时应省略回合时限（前端显示等待重连）")
	}
	if f.room(t).Result != nil {
		t.Fatal("宽限未用完不该认输")
	}

	f.tick(defaultDisconnectGrace + time.Second)
	result := f.room(t).Result
	if result == nil || result.Cause != "disconnect" {
		t.Fatalf("宽限用完后应按掉线认输，实际 %+v", result)
	}
	if result.Conceder != actor {
		t.Errorf("认输者 = %q, want %q", result.Conceder, actor)
	}
}

// TestTurnTimerDisabled 覆盖关闭回合计时（TurnTimeout 为负）。
func TestTurnTimerDisabled(t *testing.T) {
	sessions := session.NewStore()
	manager := New(Options{
		Sessions:    sessions,
		Core:        tourankicore.New(tourankicore.Options{Logger: zap.NewNop()}),
		Logger:      zap.NewNop(),
		TurnTimeout: -1,
	})
	sink := &captureSink{}
	manager.SetSink(sink)

	players := make([]session.Session, 0, 3)
	for index := range 3 {
		created, err := sessions.Create("玩家" + strconv.Itoa(index+1))
		if err != nil {
			t.Fatalf("create session: %v", err)
		}
		sessions.SetOnline(created.PlayerID, true)
		players = append(players, created)
	}
	seed := int64(1)
	created, apiErr := manager.Create(players[0].PlayerID, "无计时房", 3, true, json.RawMessage(`{"mode":"basic"}`), &seed)
	if apiErr != nil {
		t.Fatalf("create room: %v", apiErr)
	}
	for _, player := range players[1:] {
		if _, apiErr := manager.Join(created.RoomID, player.PlayerID); apiErr != nil {
			t.Fatalf("join: %v", apiErr)
		}
	}
	for _, player := range players {
		if _, apiErr := manager.Ready(created.RoomID, player.PlayerID, true); apiErr != nil {
			t.Fatalf("ready: %v", apiErr)
		}
	}
	if _, apiErr := manager.Start(created.RoomID, players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}

	snapshot, apiErr := manager.Snapshot(created.RoomID)
	if apiErr != nil {
		t.Fatalf("snapshot: %v", apiErr)
	}
	if snapshot.TurnDeadline != nil {
		t.Error("关闭回合计时后不该给出时限")
	}
	mark := sink.window()
	manager.Tick(time.Now().Add(24 * time.Hour))
	if len(sink.since(mark)) != 0 {
		t.Error("关闭回合计时后 Tick 不该有任何动作")
	}
}

// TestHumanActionResetsTimeoutStrikes 覆盖「玩家自己行动后连续超时清零」。
//
// 差异验证：对照 TestTurnTimerAutoPlaysAndConcedes 的「连续超时达到阈值后认输」——
// 同样一路超时，若该玩家在自己的回合里行动过一次，计数清零，到下一轮都不会认输。
func TestHumanActionResetsTimeoutStrikes(t *testing.T) {
	f := newTimerFixture(t, 2)
	idle := f.players[0].PlayerID
	others := []string{f.players[1].PlayerID, f.players[2].PlayerID}

	// 第一轮：只有 p1 挂机（其余人正常行动）→ p1 记 1 次超时，不认输。
	for range 3 {
		f.tick(31 * time.Second)
	}
	for _, player := range others {
		f.playTurn(t, player)
	}
	if result := f.room(t).Result; result != nil {
		t.Fatalf("p1 第一次超时不该认输：%+v", result)
	}

	// 第二轮：p1 自己行动（连续超时清零），其余人照常。
	f.playTurn(t, idle)
	for _, player := range others {
		f.playTurn(t, player)
	}

	// 第三轮：p1 再挂机一轮 —— 因为第二轮清零，此时只有 1 次，仍不该认输。
	// （对照：若没有清零，这里就是第 2 次，会按 TestTurnTimerAutoPlaysAndConcedes 判负。）
	for range 3 {
		f.tick(31 * time.Second)
	}
	if result := f.room(t).Result; result != nil {
		t.Fatalf("清零后 p1 再挂机一轮不该认输：%+v", result)
	}
}

// TestSetBotsManagesReadyOnlineRoster 覆盖房主权限、容量与 Bot 的大厅投影。
func TestSetBotsManagesReadyOnlineRoster(t *testing.T) {
	sessions := session.NewStore()
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	counter := 0
	manager := New(Options{
		Sessions: sessions,
		Core:     engine,
		Logger:   zap.NewNop(),
		NewID: func(prefix string) string {
			counter++
			return prefix + "-bot-test-" + strconv.Itoa(counter)
		},
		BotActionDelay: -1,
	})
	host, err := sessions.Create("房主")
	if err != nil {
		t.Fatal(err)
	}
	guest, err := sessions.Create("客人")
	if err != nil {
		t.Fatal(err)
	}
	created, apiErr := manager.Create(host.PlayerID, "Bot 测试房", 4, true, nil, nil)
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	if _, apiErr = manager.Join(created.RoomID, guest.PlayerID); apiErr != nil {
		t.Fatal(apiErr)
	}

	if _, denied := manager.SetBots(created.RoomID, guest.PlayerID, 1); denied == nil || denied.Code != api.CodeNotHost {
		t.Fatalf("非房主调整 Bot = %v, want NOT_HOST", denied)
	}
	withBots, apiErr := manager.SetBots(created.RoomID, host.PlayerID, 2)
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	if len(withBots.Players) != 4 {
		t.Fatalf("玩家数 = %d, want 4", len(withBots.Players))
	}
	for index, player := range withBots.Players[2:] {
		if !player.Bot || !player.Online || !player.Ready {
			t.Errorf("Bot %d 投影 = %+v, want bot/online/ready", index+1, player)
		}
	}

	withoutBots, apiErr := manager.SetBots(created.RoomID, host.PlayerID, 0)
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	if len(withoutBots.Players) != 2 || withoutBots.Players[0].Seat != 0 || withoutBots.Players[1].Seat != 1 {
		t.Fatalf("移除 Bot 后席位 = %+v", withoutBots.Players)
	}
	if _, tooMany := manager.SetBots(created.RoomID, host.PlayerID, 3); tooMany == nil || tooMany.Code != api.CodeBadMessage {
		t.Fatalf("超容量调整 = %v, want BAD_MESSAGE", tooMany)
	}
}

// TestBotsAutomaticallyReturnTurnToHuman 使用真实 Core 验证 Bot 会处理落位、移动、询问与攻击，
// 连续走完自己的回合后把行动权交还给真人。
func TestBotsAutomaticallyReturnTurnToHuman(t *testing.T) {
	sessions := session.NewStore()
	host, err := sessions.Create("单人测试者")
	if err != nil {
		t.Fatal(err)
	}
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	var next func()
	manager := New(Options{
		Sessions:       sessions,
		Core:           engine,
		Logger:         zap.NewNop(),
		BotActionDelay: -1,
		AfterFunc:      func(_ time.Duration, run func()) func() { next = run; return func() { next = nil } },
	})
	t.Cleanup(manager.Close)
	sink := &captureSink{}
	manager.SetSink(sink)
	seed := int64(55)
	created, apiErr := manager.Create(host.PlayerID, "自动 Bot 房", 3, true, json.RawMessage(`{"mode":"basic"}`), &seed)
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	if _, apiErr = manager.SetBots(created.RoomID, host.PlayerID, 2); apiErr != nil {
		t.Fatal(apiErr)
	}
	if _, apiErr = manager.Ready(created.RoomID, host.PlayerID, true); apiErr != nil {
		t.Fatal(apiErr)
	}
	sessions.SetOnline(host.PlayerID, true)
	if _, apiErr = manager.Start(created.RoomID, host.PlayerID); apiErr != nil {
		t.Fatal(apiErr)
	}

	type visibleState struct {
		Round int `json:"round"`
	}
	read := func() (*api.RoomState, int) {
		view, stateErr := manager.State(created.RoomID, host.PlayerID, nil)
		if stateErr != nil {
			t.Fatal(stateErr)
		}
		var state visibleState
		if err := json.Unmarshal(view.State, &state); err != nil {
			t.Fatal(err)
		}
		return view, state.Round
	}

	initialRound := 0
	for range 96 {
		view, round := read()
		if view.Room.TurnPlayer != host.PlayerID {
			if next == nil {
				t.Fatal("Bot 未安排下一步")
			}
			action := next
			next = nil
			action()
			continue
		}
		if initialRound == 0 {
			initialRound = round
		} else if round > initialRound {
			return
		}
		var actions []json.RawMessage
		if err := json.Unmarshal(view.LegalActions, &actions); err != nil || len(actions) == 0 {
			t.Fatalf("真人未获得合法动作: %s", view.LegalActions)
		}
		if err := manager.Action(t.Context(), created.RoomID, host.PlayerID, "human-step", actions[0], sink.reply(host.PlayerID)); err != nil {
			t.Fatal(err)
		}
	}
	view, round := read()
	t.Fatalf("Bot 未完成轮转：round=%d turn=%s phase=%s", round, view.Room.TurnPlayer, view.Room.Phase)
}
