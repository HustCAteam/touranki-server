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
}

func newFixture(t *testing.T, playerCount int, ruleset string) *fixture {
	t.Helper()
	sessions := session.NewStore()
	engine := tourankicore.New(tourankicore.Options{Logger: zap.NewNop()})
	counter := 0
	manager := New(Options{
		Sessions: sessions,
		Core:     engine,
		Logger:   zap.NewNop(),
		Now:      func() time.Time { return time.Date(2026, 9, 18, 12, 0, 0, 0, time.UTC) },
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
	return &fixture{manager: manager, sink: sink, sessions: sessions, players: players, roomID: created.RoomID}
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
			// private 就是 Core 视图里的 private 部分（README 6.3）。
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

// TestStartKeepsRoleCardsPrivate 断言开局发牌时，每个人的角色卡只发给他本人（README §7）。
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
		if apiErr := f.manager.Action(context.Background(), f.roomID, actor, requestID, action); apiErr != nil {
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

// panickingEngine 是一个必定 panic 的假引擎，用于验证调用边界的兜底。
//
// 回归背景：Core 是进程内库调用，一次 panic 会带走整个 Server；桥接层必须 recover
// 并转成错误（Core 侧确实出现过空指针 panic：create 缺 ruleset，现已修复，但兜底不能少）。
type panickingEngine struct{}

func (panickingEngine) Handle(context.Context, []byte) ([]byte, error) {
	panic("core boom")
}

// TestCorePanicIsContained 覆盖进程内 Core 发生 panic 时的兜底：Server 必须活着。
func TestCorePanicIsContained(t *testing.T) {
	bridge := &coreBridge{core: panickingEngine{}, logger: zap.NewNop()}
	if _, err := bridge.handle(context.Background(), []byte(`{"protocol":1}`)); err == nil {
		t.Fatal("expected the bridge to contain the core panic and return an error")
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
	raw, err := bridge.handle(context.Background(), payload)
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
	if apiErr := f.manager.Action(context.Background(), f.roomID, f.players[0].PlayerID, "c-1", json.RawMessage(`{"type":"move","mode":"dice"}`)); apiErr != nil {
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
