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

// TestAutoActionsAttackStepListsAttackFallbacks 覆盖攻击步骤的候选：
// pass → 逐个合法目标 → 「射程内全体」（持有歌仙与动物时必须正好命中全体，单目标会被拒）。
func TestAutoActionsAttackStepListsAttackFallbacks(t *testing.T) {
	created := &room{
		turnPlayer:         "p-1",
		turnStep:           "attack",
		legalAttackTargets: []string{"p-2", "p-3"},
	}

	actions := created.autoActions()
	if len(actions) != 4 {
		t.Fatalf("候选数 = %d, want 4（pass + 两个单目标 + 全体）：%v", len(actions), actions)
	}
	if got := canonicalJSON(t, actions[0]); got != `{"type":"pass"}` {
		t.Errorf("第一个候选 = %s, want pass（能放弃就先放弃）", got)
	}

	targets := make(map[string]bool)
	for _, action := range actions[1:3] {
		var parsed struct {
			Type    string   `json:"type"`
			Targets []string `json:"targets"`
		}
		if err := json.Unmarshal(action, &parsed); err != nil {
			t.Fatalf("unmarshal %s: %v", action, err)
		}
		if parsed.Type != "attack" || len(parsed.Targets) != 1 {
			t.Fatalf("候选 = %s, want 单目标 attack", action)
		}
		targets[parsed.Targets[0]] = true
	}
	if !targets["p-2"] || !targets["p-3"] {
		t.Errorf("单目标候选 = %v, want 含 p-2 与 p-3", targets)
	}
	if got := canonicalJSON(t, actions[3]); got != `{"targets":["p-2","p-3"],"type":"attack"}` {
		t.Errorf("最后一个候选 = %s, want 射程内全体 [p-2 p-3]", got)
	}
}

func TestBotActionsPreferAttackBeforePass(t *testing.T) {
	created := &room{
		turnStep:           "attack",
		legalAttackTargets: []string{"p-2"},
	}

	actions := created.botActions()
	if len(actions) != 2 {
		t.Fatalf("候选数 = %d, want 2：%v", len(actions), actions)
	}
	if got := canonicalJSON(t, actions[0]); got != `{"targets":["p-2"],"type":"attack"}` {
		t.Errorf("Bot 第一候选 = %s, want attack", got)
	}
	if got := canonicalJSON(t, actions[1]); got != `{"type":"pass"}` {
		t.Errorf("Bot 最后候选 = %s, want pass 回退", got)
	}
}

// TestAutoActionsOtherSteps 覆盖其余步骤的候选：移动掷骰、场所放弃、有 pending 时回应第一个选项。
func TestAutoActionsOtherSteps(t *testing.T) {
	tests := []struct {
		name      string
		created   *room
		wantCount int
		wantFirst string
	}{
		{
			name:      "移动步骤掷骰",
			created:   &room{turnStep: "move"},
			wantCount: 1,
			wantFirst: `{"type":"move","mode":"dice"}`,
		},
		{
			name:      "场所步骤放弃",
			created:   &room{turnStep: "area"},
			wantCount: 1,
			wantFirst: `{"type":"pass"}`,
		},
		{
			name:      "yes_no 询问取最后一个选项（不使用）",
			created:   &room{turnStep: "turn_start", pendingTo: "p-2", pendingRaw: json.RawMessage(`{"prompt_id":"pr-2","kind":"yes_no","options":[{"value":true},{"value":false}]}`)},
			wantCount: 1,
			wantFirst: `{"type":"respond","prompt_id":"pr-2","value":false}`,
		},
		{
			name:      "有 pending 时回应第一个选项",
			created:   &room{turnStep: "attack", pendingTo: "p-2", pendingRaw: json.RawMessage(`{"prompt_id":"pr-1","options":[{"value":"obey"},{"value":"nothing"}]}`)},
			wantCount: 1,
			wantFirst: `{"type":"respond","prompt_id":"pr-1","value":"obey"}`,
		},
		{
			name:      "无法代打的步骤没有候选",
			created:   &room{turnStep: "turn_start"},
			wantCount: 0,
			wantFirst: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actions := tt.created.autoActions()
			if len(actions) != tt.wantCount {
				t.Fatalf("候选数 = %d, want %d：%v", len(actions), tt.wantCount, actions)
			}
			if tt.wantCount > 0 {
				if got, want := canonicalJSON(t, actions[0]), canonicalJSON(t, json.RawMessage(tt.wantFirst)); got != want {
					t.Errorf("第一个候选 = %s, want %s", got, want)
				}
			}
		})
	}
}

// TestTimeoutWithoutLegalAutoPlayDoesNotStrike 覆盖「代打打不动」时的策略：只顺延时限、不记超时。
//
// 做法：把房间的回合步骤改成代打没有候选的值（等价于所有候选都被 Core 拒绝），再让它超时。
// 阈值设为 1 次超时即认输，因此这个用例能区分「不计数」与「计数」。
func TestTimeoutWithoutLegalAutoPlayDoesNotStrike(t *testing.T) {
	f := newTimerFixture(t, 1)
	idle := f.players[0].PlayerID

	f.manager.mu.Lock()
	target := f.manager.rooms[f.roomID]
	f.manager.mu.Unlock()
	if target == nil {
		t.Fatal("room not found")
	}

	target.mu.Lock()
	target.turnPlayer = idle
	target.turnStep = "no_such_step"
	// 开局落位可能留下 choose_place 询问：这里要考察的是「没有候选动作」这条路径，
	// 所以把 pending 一并清掉（有 pending 时代打会去回应它）。
	target.pendingTo = ""
	target.pendingRaw = nil
	beforeSeq := target.seq
	beforeDeadline := target.deadline
	target.mu.Unlock()

	f.tick(31 * time.Second)

	if result := f.room(t).Result; result != nil {
		t.Fatalf("代打打不动时不该判认输：%+v", result)
	}
	target.mu.Lock()
	deadline, step, afterSeq := target.deadline, target.turnStep, target.seq
	target.mu.Unlock()

	if deadline.IsZero() {
		t.Error("代打打不动时应顺延时限，而不是清空")
	}
	if !deadline.After(beforeDeadline) {
		t.Errorf("时限未顺延：%v → %v", beforeDeadline, deadline)
	}
	if step != "no_such_step" {
		t.Errorf("step = %q, want 保持 no_such_step（不该有动作被应用）", step)
	}
	if afterSeq != beforeSeq {
		t.Errorf("seq = %d → %d，want 不变（没有动作被应用）", beforeSeq, afterSeq)
	}
}

// canonicalJSON 把候选动作规范化成可比字符串。
func canonicalJSON(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("unmarshal %s: %v", raw, err)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %v: %v", value, err)
	}
	return string(encoded)
}

// scriptedCore 是按脚本应答的假 Core：把某些 action.type 一律以 ILLEGAL_ACTION 拒绝。
//
// 用途：制造「第一个候选被 Core 拒绝、必须换下一个候选」的局面 —— 真 Core 只在
// 「必须攻击」等规则情境下才会拒绝 pass，这类局面很难在房间层构造出来。
type scriptedCore struct {
	mu     sync.Mutex
	seen   []string        // 收到的动作摘要序列
	reject map[string]bool // action.type → 是否拒绝
	// rejectShortAttack 模拟「歌仙与动物」：单目标攻击会被拒绝，只有正好命中全体才行。
	rejectShortAttack bool
	actors            []string // create 请求里的玩家 id（用于组装 state）
}

func (c *scriptedCore) Handle(_ context.Context, req []byte) ([]byte, error) {
	var parsed struct {
		RequestID string `json:"request_id"`
		GameID    string `json:"game_id"`
		Action    struct {
			Type    string   `json:"type"`
			Targets []string `json:"targets"`
			Players []struct {
				ID string `json:"id"`
			} `json:"players"`
		} `json:"action"`
	}
	if err := json.Unmarshal(req, &parsed); err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.seen = append(c.seen, parsed.Action.Type)
	if parsed.Action.Type == "attack" && len(parsed.Action.Targets) == 1 {
		c.seen[len(c.seen)-1] = "attack:1"
	}
	if parsed.Action.Type == "create" {
		c.actors = c.actors[:0]
		for _, player := range parsed.Action.Players {
			c.actors = append(c.actors, player.ID)
		}
	}
	reject := c.reject[parsed.Action.Type]
	if c.rejectShortAttack && parsed.Action.Type == "attack" && len(parsed.Action.Targets) == 1 {
		reject = true
	}
	state := c.state()
	c.mu.Unlock()

	if reject {
		return []byte(fmt.Sprintf(
			`{"protocol":1,"request_id":%q,"game_id":%q,"seq":0,"ok":false,"error":{"code":"ILLEGAL_ACTION","message":"rejected by script"}}`,
			parsed.RequestID, parsed.GameID)), nil
	}
	return []byte(fmt.Sprintf(
		`{"protocol":1,"request_id":%q,"game_id":%q,"seq":1,"ok":true,"state":%s,"pending":null,"events":[]}`,
		parsed.RequestID, parsed.GameID, state)), nil
}

// LegalActions 为脚本假引擎给出「没有可提交动作」的默认值。
//
// 注意事项：代打（autoActions）走的是 Core 状态里的 turn.step / pending，
// 不依赖合法动作列表；这里只需满足 coreEngine 接口。
func (c *scriptedCore) LegalActions(string, string) ([]tourankicore.LegalAction, error) {
	return nil, nil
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
	// 合法攻击目标 = 除行动者自己以外的全部玩家（脚本里的「射程内全体」）。
	legal := make([]string, 0, len(c.actors))
	for index, id := range c.actors {
		if index == 0 {
			continue
		}
		legal = append(legal, fmt.Sprintf("%q", id))
	}
	return json.RawMessage(fmt.Sprintf(
		`{"phase":"running","round":1,"turn":{"player":%q,"step":"move","extra_turns":0,"legal_attack_targets":[%s]},"players":[%s]}`,
		first, strings.Join(legal, ","), strings.Join(players, ",")))
}

func (c *scriptedCore) actions() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.seen...)
}

// newScriptedFixture 用假 Core 建好一个「运行中」的 3 人房间（可控时钟、全员在线已准备）。
func newScriptedFixture(t *testing.T, core coreEngine) (*Manager, []session.Session, string, *testClock) {
	t.Helper()
	sessions := session.NewStore()
	clock := newTestClock()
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
	core := &scriptedCore{reject: map[string]bool{"pass": true}}
	manager, players, roomID, clock := newScriptedFixture(t, core)
	actor := players[0].PlayerID

	manager.mu.Lock()
	target := manager.rooms[roomID]
	manager.mu.Unlock()
	if target == nil {
		t.Fatal("room not found")
	}

	target.mu.Lock()
	target.turnPlayer = actor
	target.turnStep = "attack"
	target.legalAttackTargets = []string{players[1].PlayerID, players[2].PlayerID}
	target.deadline = clock.Now().Add(-time.Second) // 已超时
	target.mu.Unlock()

	manager.Tick(clock.Now())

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
	if len(target.pendingRaw) > 0 {
		t.Error("假 Core 不产生 pending，不该有待处理选择")
	}
	if !deadline.After(clock.Now()) {
		t.Error("打出动作之后时限应当被重挂")
	}
}

// TestAutoPlayTriesWholeRangeAttack 覆盖「歌仙与动物」这类要求正好命中射程内全体的攻击。
//
// 背景：攻击不是「任选一个目标」—— 持有歌仙与动物（射程内全体）时单目标攻击会被 Core 拒绝，
// 而「只要有可能就必须攻击」的玩家又不能 pass。代打必须先试单目标、再试「射程内全体」，
// 否则候选全部失败，房间会一直顺延时限（永久卡住）。
func TestAutoPlayTriesWholeRangeAttack(t *testing.T) {
	core := &scriptedCore{reject: map[string]bool{"pass": true}, rejectShortAttack: true}
	manager, players, roomID, clock := newScriptedFixture(t, core)

	manager.mu.Lock()
	target := manager.rooms[roomID]
	manager.mu.Unlock()
	if target == nil {
		t.Fatal("room not found")
	}

	target.mu.Lock()
	target.turnPlayer = players[0].PlayerID
	target.turnStep = "attack"
	target.legalAttackTargets = []string{players[1].PlayerID, players[2].PlayerID}
	target.deadline = clock.Now().Add(-time.Second)
	target.mu.Unlock()

	manager.Tick(clock.Now())

	actions := core.actions()
	if len(actions) < 4 {
		t.Fatalf("代打只发了 %v, want [..., pass, attack:1, attack:1, attack]", actions)
	}
	tail := actions[len(actions)-4:]
	if tail[0] != "pass" || tail[3] != "attack" {
		t.Fatalf("代打动作序列结尾 = %v, want [pass attack:1 attack:1 attack]", tail)
	}

	target.mu.Lock()
	deadline := target.deadline
	target.mu.Unlock()
	if !deadline.After(clock.Now()) {
		t.Error("打出「射程内全体」攻击之后时限应当被重挂")
	}
}
