package room

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	tourankicore "touranki-core"

	"touranki-server/internal/session"
)

// 本文件验收「回合超时替玩家代打」的候选动作与失败策略。
//
// 背景：攻击步骤原先只代打 pass，但持有「火の鳥」或公开身份后的琪露诺**只要有可能就必须攻击**，
// Core 会拒绝 pass；代打失败却照样记了玩家一次超时，连续几轮就把玩家判认输 ——
// 相当于「因为服务器不会打，判玩家输」。现在改为依次尝试候选动作，只有真正打出动作才记超时。

func TestDecisionMemoryFollowsVisibility(t *testing.T) {
	r := room{members: []member{{playerID: "a"}, {playerID: "b"}}}
	o := outcome{seq: 4, events: []coreEvent{
		{seq: 2, visibility: "private", to: []string{"a"}, raw: json.RawMessage(`{"type":"revealed","data":{"player":"c","role":"nue"}}`)},
		{seq: 3, visibility: "public", raw: json.RawMessage(`{"type":"died","data":{"player":"d","by":"a","cause":"attack"}}`)},
		{seq: 4, visibility: "public", raw: json.RawMessage(`{"type":"extra_turn","data":{"player":"b"}}`)},
		{seq: 4, visibility: "public", raw: json.RawMessage(`{"type":"turn_started","data":{"player":"b"}}`)},
	}}
	r.observe(o)
	r.lastOutcome = o
	r.observe(o)
	if r.members[0].memory.Roles["c"] != "nue" || r.members[1].memory.Roles["c"] != "" {
		t.Fatal("private role crossed seats")
	}
	for _, m := range r.members {
		if m.memory.Deaths != 1 || m.memory.Kills["a"] != 1 || !m.memory.ExtraTurn {
			t.Fatalf("incorrect public memory: %+v", m.memory)
		}
	}
}

// TestTimeoutWithoutLegalAutoPlayDoesNotStrike 覆盖「代打打不动」时的策略：只顺延时限、不记超时。
func TestTimeoutWithoutLegalAutoPlayDoesNotStrike(t *testing.T) {
	for _, tc := range []struct {
		name  string
		legal []tourankicore.LegalAction
	}{
		{"empty", nil}, {"rejected", []tourankicore.LegalAction{{Type: "pass"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := &scriptedCore{reject: map[string]bool{"pass": true}, legal: tc.legal}
			m, players, id, clock := newScriptedFixture(t, core)
			m.timeoutStrikes = 1
			before, err := m.State(id, players[0].PlayerID, nil)
			if err != nil {
				t.Fatal(err)
			}
			m.Tick(clock.Advance(31 * time.Second))
			after, err := m.State(id, players[0].PlayerID, nil)
			if err != nil {
				t.Fatal(err)
			}
			if after.Room.Result != nil || after.Seq != before.Seq || after.Room.TurnDeadline == nil || !after.Room.TurnDeadline.After(*before.Room.TurnDeadline) {
				t.Fatalf("failed automatic step changed state or deadline not renewed: %+v", after)
			}
		})
	}
}

// scriptedCore 是按脚本应答的假 Core：把某些 action.type 一律以 ILLEGAL_ACTION 拒绝。
//
// 用途：制造「第一个候选被 Core 拒绝、必须换下一个候选」的局面 —— 真 Core 只在
// 「必须攻击」等规则情境下才会拒绝 pass，这类局面很难在房间层构造出来。
type scriptedCore struct {
	mu     sync.Mutex
	seen   []string                   // 收到的动作摘要序列
	reject map[string]bool            // action.type → 是否拒绝
	legal  []tourankicore.LegalAction // Core 权威枚举的动作
	// requireAttackAll 模拟只接受 Master Spark 显式全体攻击的规则。
	requireAttackAll bool
	attackChoices    bool
	seq              int64
	actors           []string // create 请求里的玩家 id（用于组装 state）
}

func (c *scriptedCore) DeleteGame(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.actors = nil
	return nil
}

func (c *scriptedCore) HandlePlayer(ctx context.Context, req []byte) ([]byte, error) {
	return c.Handle(ctx, req)
}

func (c *scriptedCore) Handle(_ context.Context, req []byte) ([]byte, error) {
	var parsed struct {
		RequestID string `json:"request_id"`
		GameID    string `json:"game_id"`
		Action    struct {
			Type      string   `json:"type"`
			Targets   []string `json:"targets"`
			AttackAll bool     `json:"attack_all"`
			Players   []struct {
				ID string `json:"id"`
			} `json:"players"`
		} `json:"action"`
	}
	if err := json.Unmarshal(req, &parsed); err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.seen = append(c.seen, parsed.Action.Type)
	if parsed.Action.Type == "attack" {
		switch {
		case parsed.Action.AttackAll:
			c.seen[len(c.seen)-1] = "attack:all"
		case len(parsed.Action.Targets) == 1:
			c.seen[len(c.seen)-1] = "attack:1"
		}
	}
	if parsed.Action.Type == "create" {
		c.actors = c.actors[:0]
		for _, player := range parsed.Action.Players {
			c.actors = append(c.actors, player.ID)
		}
	}
	reject := c.reject[parsed.Action.Type]
	if c.requireAttackAll && parsed.Action.Type == "attack" && !parsed.Action.AttackAll {
		reject = true
	}
	if !reject && parsed.Action.Type != "state" {
		c.seq++
	}
	seq := c.seq
	events := "[]"
	if parsed.Action.Type == "start" {
		events = fmt.Sprintf(`[{"seq":%d,"type":"turn_started","visibility":"public","data":{"player":%q}}]`, seq, c.actors[0])
		if c.attackChoices {
			c.legal = []tourankicore.LegalAction{{Type: "pass"}, {Type: "attack", Targets: c.actors[1:2]}, {Type: "attack", Targets: c.actors[2:3]}}
			if c.requireAttackAll {
				c.legal = append(c.legal, tourankicore.LegalAction{Type: "attack", Targets: c.actors[1:], AttackAll: true})
			}
		}
	}
	state := c.state()
	c.mu.Unlock()

	if reject {
		return []byte(fmt.Sprintf(
			`{"protocol":1,"request_id":%q,"game_id":%q,"seq":0,"ok":false,"error":{"code":"ILLEGAL_ACTION","message":"rejected by script"}}`,
			parsed.RequestID, parsed.GameID)), nil
	}
	return []byte(fmt.Sprintf(
		`{"protocol":1,"request_id":%q,"game_id":%q,"seq":%d,"ok":true,"state":%s,"pending":null,"events":%s}`,
		parsed.RequestID, parsed.GameID, seq, state, events)), nil
}

// LegalActions 返回测试显式配置的权威动作列表。
func (c *scriptedCore) LegalActions(string, string) ([]tourankicore.LegalAction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]tourankicore.LegalAction(nil), c.legal...), nil
}

// state 组装一份「进行中」的状态（调用方需持有锁）。
func (c *scriptedCore) state() json.RawMessage {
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

func (c *scriptedCore) actions() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.seen...)
}

// newScriptedFixture 用假 Core 建好一个「运行中」的 3 人房间（可控时钟、全员在线已准备）。
func newScriptedFixture(t *testing.T, core coreEngine) (*Manager, []session.Session, string, *testClock) {
	t.Helper()
	clock := newTestClock()
	sessions := session.NewStoreWithClock(clock.Now)
	counter := 0
	manager := New(Options{
		Sessions:       sessions,
		Core:           core,
		Logger:         zap.NewNop(),
		Now:            clock.Now,
		TurnTimeout:    30 * time.Second,
		TimeoutStrikes: 3,
		NewID: func(prefix string) string {
			counter++
			return prefix + "-s" + strconv.Itoa(counter)
		},
	})
	manager.SetSink(&captureSink{})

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
	created, apiErr := manager.Create(players[0].PlayerID, "脚本房", 3, true, json.RawMessage(`{"mode":"normal"}`), &seed)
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
	return manager, players, created.RoomID, clock
}

// TestAutoPlayTriesNextCandidateWhenCoreRejects 覆盖「候选被 Core 拒绝 → 换下一个候选」。
//
// 背景（回归）：applyAction 对「Core 拒绝动作」返回 nil（它只把 response 回给玩家），
// 早期实现把返回值当作「候选失败」的信号，于是攻击步骤第一个候选 pass 被拒后就被当成成功：
// 攻击回退从不执行、被拒的 pass 仍记玩家一次超时、时限也不重挂（下一 Tick 立刻重试同一 pass）。
// 这个用例把这条路径钉死：假 Core 只拒绝 pass，代打必须接着尝试攻击。
func TestAutoPlayTriesNextCandidateWhenCoreRejects(t *testing.T) {
	core := &scriptedCore{reject: map[string]bool{"pass": true}, attackChoices: true}
	manager, players, roomID, clock := newScriptedFixture(t, core)
	actor := players[0].PlayerID

	manager.mu.Lock()
	target := manager.rooms[roomID]
	manager.mu.Unlock()
	if target == nil {
		t.Fatal("room not found")
	}

	manager.Tick(clock.Advance(31 * time.Second))

	actions := core.actions()
	if len(actions) < 2 {
		t.Fatalf("代打只发了 %v, want 至少 [pass attack]", actions)
	}
	// 假 Core 只拒绝 pass → 第一个单目标攻击候选就应当被接受（"attack:1" 是单目标标记）。
	last, secondLast := actions[len(actions)-1], actions[len(actions)-2]
	if secondLast != "pass" || last != "attack:1" {
		t.Fatalf("代打动作序列结尾 = [%s %s], want [pass attack:1]", secondLast, last)
	}

	target.mu.Lock()
	member, seated := target.memberOf(actor)
	deadline := target.deadline
	target.mu.Unlock()
	if !seated || member.timeouts != 1 {
		t.Errorf("timeouts = %d, want 1（挂机记一次超时）", member.timeouts)
	}
	if len(target.lastOutcome.pending) > 0 {
		t.Error("假 Core 不产生 pending，不该有待处理选择")
	}
	if !deadline.After(clock.Now()) {
		t.Error("打出动作之后时限应当被重挂")
	}
}

// TestAutoPlayPreservesExplicitAttackAll 覆盖 Master Spark 的显式全体攻击模式。
//
// Master Spark 不能由「targets 恰好包含全体」推断；请求必须保留 Core 合法动作里的
// attack_all=true。即使其他候选被拒，也不能丢失全体模式。
func TestAutoPlayPreservesExplicitAttackAll(t *testing.T) {
	core := &scriptedCore{reject: map[string]bool{"pass": true}, requireAttackAll: true, attackChoices: true}
	manager, _, roomID, clock := newScriptedFixture(t, core)

	manager.mu.Lock()
	target := manager.rooms[roomID]
	manager.mu.Unlock()
	if target == nil {
		t.Fatal("room not found")
	}

	manager.Tick(clock.Advance(31 * time.Second))

	actions := core.actions()
	if len(actions) == 0 || actions[len(actions)-1] != "attack:all" {
		t.Fatalf("未提交明确的全体攻击: %v", actions)
	}

	target.mu.Lock()
	deadline := target.deadline
	target.mu.Unlock()
	if !deadline.After(clock.Now()) {
		t.Error("打出 Master Spark 显式全体攻击之后时限应当被重挂")
	}
}
