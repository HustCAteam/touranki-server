package room

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"

	"go.uber.org/zap"
	tourankicore "touranki-core"

	"touranki-server/internal/api"
	"touranki-server/internal/session"
)

// 本文件覆盖 README 5.4 / 6.3 新增的 legal_actions 与 waiting_for：
// 两个字段都必须在 state 消息与状态查询里出现，且 legal_actions 必须**按收件人**算
// （询问归属者能回应、其他人只能等待），绝不能给全房间复用同一份列表。

// pendingCore 是按脚本应答的假 Core：固定返回一份「第二个玩家正在回应询问」的状态，
// 并按收件人给出不同的合法动作列表。
//
// 用途：真实 Core 的按收件人枚举由 Core 自己的测试覆盖；这里验证 Server 的接线 ——
// 每个收件人各问一次、写进自己那条消息、waiting_for 取 pending.player。
type pendingCore struct {
	mu     sync.Mutex
	actors []string // create 请求里的玩家 id
	asked  []string // 收到合法动作查询的收件人，按调用顺序
}

func (c *pendingCore) Handle(_ context.Context, req []byte) ([]byte, error) {
	var parsed struct {
		RequestID string `json:"request_id"`
		GameID    string `json:"game_id"`
		Action    struct {
			Type    string `json:"type"`
			Players []struct {
				ID string `json:"id"`
			} `json:"players"`
		} `json:"action"`
	}
	if err := json.Unmarshal(req, &parsed); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if parsed.Action.Type == "create" {
		c.actors = c.actors[:0]
		for _, player := range parsed.Action.Players {
			c.actors = append(c.actors, player.ID)
		}
	}
	state, pending := c.stateLocked(), c.pendingLocked()
	c.mu.Unlock()

	return []byte(fmt.Sprintf(
		`{"protocol":1,"request_id":%q,"game_id":%q,"seq":2,"ok":true,"state":%s,"pending":%s,"events":[]}`,
		parsed.RequestID, parsed.GameID, state, pending)), nil
}

// LegalActions 只给询问归属者候选动作（其他玩家此刻只能等待）。
func (c *pendingCore) LegalActions(_, playerID string) ([]tourankicore.LegalAction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, playerID)

	if playerID != c.owner() {
		return nil, nil
	}
	return []tourankicore.LegalAction{
		{Type: "respond", PromptID: "pr-2", Value: json.RawMessage("true")},
		{Type: "pass", PromptID: "pr-2"},
	}, nil
}

// owner 返回询问归属者（create 里的第二个玩家）；调用方必须持有锁。
func (c *pendingCore) owner() string {
	if len(c.actors) < 2 {
		return ""
	}
	return c.actors[1]
}

// askedPlayers 返回收到过合法动作查询的收件人。
func (c *pendingCore) askedPlayers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.asked...)
}

// stateLocked 组装一份「进行中」的状态（调用方需持有锁）。
func (c *pendingCore) stateLocked() json.RawMessage {
	players := make([]string, 0, len(c.actors))
	first := ""
	for index, id := range c.actors {
		players = append(players, fmt.Sprintf(`{"id":%q,"alive":true,"seat":%d}`, id, index))
		if index == 0 {
			first = id
		}
	}
	return json.RawMessage(fmt.Sprintf(
		`{"phase":"running","round":1,"turn":{"player":%q,"step":"move","extra_turns":0},"players":[%s]}`,
		first, strings.Join(players, ",")))
}

// pendingLocked 组装一份属于归属者的选择（调用方需持有锁）。
func (c *pendingCore) pendingLocked() json.RawMessage {
	return json.RawMessage(fmt.Sprintf(
		`{"prompt_id":"pr-2","player":%q,"kind":"yes_no","text":"是否使用特殊能力？",
		  "options":[{"value":true,"label":"使用"},{"value":false,"label":"不使用"}],"allow_pass":true}`,
		c.owner()))
}

// newLegalFixture 用假 Core 建好一个「运行中」的 3 人房间，并返回投递出口（便于断言消息）。
func newLegalFixture(t *testing.T, core coreEngine) (*Manager, *captureSink, []session.Session, string) {
	t.Helper()

	sessions := session.NewStore()
	clock := newTestClock()
	counter := 0
	manager := New(Options{
		Sessions: sessions,
		Core:     core,
		Logger:   zap.NewNop(),
		Now:      clock.Now,
		NewID: func(prefix string) string {
			counter++
			return prefix + "-l" + strconv.Itoa(counter)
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
	created, apiErr := manager.Create(players[0].PlayerID, "合法动作房", 3, true, json.RawMessage(`{"mode":"normal"}`), &seed)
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
	return manager, sink, players, created.RoomID
}

// stateMessages 返回这批投递里某收件人的 state 消息。
func stateMessages(messages []deliveredMessage, playerID string) []deliveredMessage {
	kept := make([]deliveredMessage, 0, 1)
	for _, message := range messages {
		if message.playerID == playerID && message.message.Type == api.MsgState {
			kept = append(kept, message)
		}
	}
	return kept
}

// TestStateMessageCarriesPerRecipientLegalActions 覆盖 WS state 消息的两个新字段。
func TestStateMessageCarriesPerRecipientLegalActions(t *testing.T) {
	core := &pendingCore{}
	manager, sink, players, roomID := newLegalFixture(t, core)
	owner := players[1].PlayerID

	mark := sink.window()
	before := len(core.askedPlayers())
	respond := json.RawMessage(`{"type":"respond","prompt_id":"pr-2","value":true}`)
	if apiErr := manager.Action(context.Background(), roomID, owner, "c-legal", respond); apiErr != nil {
		t.Fatalf("action: %v", apiErr)
	}

	seen := make(map[string]string, len(players))
	for _, player := range players {
		messages := stateMessages(sink.since(mark), player.PlayerID)
		if len(messages) != 1 {
			t.Fatalf("%s: state 消息 %d 条, want 1", player.PlayerID, len(messages))
		}
		message := messages[0].message

		// 字段必须存在（空列表要下发 []，不是 null / 缺失）。
		if len(message.LegalActions) == 0 {
			t.Errorf("%s: state 消息缺少 legal_actions", player.PlayerID)
		}
		if !strings.HasPrefix(string(message.LegalActions), "[") {
			t.Errorf("%s: legal_actions = %s, want JSON 数组", player.PlayerID, message.LegalActions)
		}
		if message.WaitingFor != owner {
			t.Errorf("%s: waiting_for = %q, want %q", player.PlayerID, message.WaitingFor, owner)
		}
		if !strings.Contains(string(messages[0].raw), `"waiting_for":"`+owner+`"`) {
			t.Errorf("%s: 消息原文缺少 waiting_for: %s", player.PlayerID, messages[0].raw)
		}

		// 询问归属者拿到 respond / pass 候选，其他人只能等待。
		hasRespond := strings.Contains(string(message.LegalActions), `"type":"respond"`)
		if want := player.PlayerID == owner; hasRespond != want {
			t.Errorf("%s: legal_actions = %s（有 respond = %v, want %v）",
				player.PlayerID, message.LegalActions, hasRespond, want)
		}
		if !hasRespond && string(message.LegalActions) != "[]" {
			t.Errorf("%s: 不是询问对象时应当只能等待，实际 %s", player.PlayerID, message.LegalActions)
		}
		seen[player.PlayerID] = string(message.LegalActions)
	}

	// 按收件人算：每个成员各问一次，不同收件人拿到的列表不同。
	asked := core.askedPlayers()[before:]
	if len(asked) != len(players) {
		t.Errorf("合法动作查询 %d 次, want %d（每个收件人各一次）", len(asked), len(players))
	}
	queried := make(map[string]bool, len(asked))
	for _, id := range asked {
		queried[id] = true
	}
	for _, player := range players {
		if !queried[player.PlayerID] {
			t.Errorf("%s 没有拿到按自己算的 legal_actions", player.PlayerID)
		}
	}
	if seen[owner] == seen[players[0].PlayerID] {
		t.Errorf("legal_actions 必须随收件人不同而不同，实际两者都是 %s", seen[owner])
	}
}

// TestStateQueryCarriesPerRecipientLegalActions 覆盖 GET /state 的两个新字段。
func TestStateQueryCarriesPerRecipientLegalActions(t *testing.T) {
	core := &pendingCore{}
	manager, _, players, roomID := newLegalFixture(t, core)
	owner := players[1].PlayerID

	ownerView, apiErr := manager.State(roomID, owner, nil)
	if apiErr != nil {
		t.Fatalf("state(owner): %v", apiErr)
	}
	otherView, apiErr := manager.State(roomID, players[0].PlayerID, nil)
	if apiErr != nil {
		t.Fatalf("state(other): %v", apiErr)
	}

	for name, view := range map[string]*api.RoomState{"owner": ownerView, "other": otherView} {
		if len(view.LegalActions) == 0 {
			t.Errorf("%s: 状态查询缺少 legal_actions", name)
		}
		if view.WaitingFor != owner {
			t.Errorf("%s: waiting_for = %q, want %q", name, view.WaitingFor, owner)
		}
		encoded, err := json.Marshal(view)
		if err != nil {
			t.Fatalf("%s: marshal state: %v", name, err)
		}
		if !strings.Contains(string(encoded), `"legal_actions":[`) || !strings.Contains(string(encoded), `"waiting_for":"`+owner+`"`) {
			t.Errorf("%s: 响应体缺少新字段: %s", name, encoded)
		}
	}

	if !strings.Contains(string(ownerView.LegalActions), `"type":"respond"`) {
		t.Errorf("owner: legal_actions = %s, want 含 respond", ownerView.LegalActions)
	}
	if string(otherView.LegalActions) != "[]" {
		t.Errorf("other: legal_actions = %s, want []", otherView.LegalActions)
	}
	if string(ownerView.LegalActions) == string(otherView.LegalActions) {
		t.Error("legal_actions 必须随收件人不同而不同")
	}
}

// TestStateMessageCarriesRealCoreLegalActions 用真实 Core 校验接线：
// 开局后的 state 消息里，行动者有候选动作、其他人只能等待。
func TestStateMessageCarriesRealCoreLegalActions(t *testing.T) {
	fixture := newFixture(t, 3, `{"mode":"basic"}`)
	mark := fixture.sink.window()

	if _, apiErr := fixture.manager.Start(fixture.roomID, fixture.players[0].PlayerID); apiErr != nil {
		t.Fatalf("start: %v", apiErr)
	}

	listed := make(map[string]string, len(fixture.players))
	for _, player := range fixture.players {
		messages := stateMessages(fixture.sink.since(mark), player.PlayerID)
		if len(messages) == 0 {
			t.Fatalf("%s: 开局后没有收到 state 消息", player.PlayerID)
		}
		message := messages[len(messages)-1].message
		if len(message.LegalActions) == 0 {
			t.Errorf("%s: state 消息缺少 legal_actions", player.PlayerID)
			continue
		}

		var actions []struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(message.LegalActions, &actions); err != nil {
			t.Errorf("%s: legal_actions 不是动作数组: %s", player.PlayerID, message.LegalActions)
			continue
		}
		for _, action := range actions {
			if action.Type == "" {
				t.Errorf("%s: 候选动作缺少 type: %s", player.PlayerID, message.LegalActions)
			}
		}
		listed[player.PlayerID] = string(message.LegalActions)
	}

	// 真实 Core 按收件人枚举：行动者与旁观者拿到的列表必须不同。
	distinct := map[string]bool{}
	for _, encoded := range listed {
		distinct[encoded] = true
	}
	if len(distinct) < 2 {
		t.Errorf("legal_actions 必须随收件人不同而不同，实际全部是 %v", listed)
	}
}
