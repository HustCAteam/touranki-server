package room

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	core "touranki-core"
	"touranki-server/internal/api"
)

const schedulerTimeout = 30 * time.Second

// 手动交付到期任务。即使 cancel 已返回，测试仍可交付被系统取走的旧回调。
type schedulerTask struct {
	due  time.Time
	fire func()
}

type schedulerFixture struct {
	fixture
	task *schedulerTask
}

func newSchedulerFixture(t *testing.T, engine coreEngine, seats int, timeout time.Duration, strikes int) *schedulerFixture {
	t.Helper()
	f := &schedulerFixture{fixture: fixture{clock: newTestClock(), sink: &captureSink{}}}
	bot, request := 0, 0
	f.manager = New(Options{
		Core: engine, Now: f.clock.Now, TurnTimeout: timeout, TimeoutStrikes: strikes,
		BotActionDelay: time.Second,
		AfterFunc: func(d time.Duration, fire func()) func() {
			if f.task != nil {
				t.Error("同房间同时挂了两个 Bot 任务")
			}
			task := &schedulerTask{f.clock.Now().Add(d), fire}
			f.task = task
			return func() {
				if f.task == task {
					f.task = nil
				}
			}
		},
		// 重建时刻意复用房间、对局、Bot 的全部 id。
		NewID: func(prefix string) string {
			switch prefix {
			case "r":
				bot = 0
			case "bot":
				bot++
				return fmt.Sprintf("bot-%d", bot)
			case "c":
				request++
				return fmt.Sprintf("c-%d", request)
			}
			return prefix + "-scheduler"
		},
	})
	f.manager.SetSink(f.sink)
	t.Cleanup(f.manager.Close)
	f.start(t, seats)
	return f
}

func (f *schedulerFixture) start(t *testing.T, seats int) {
	t.Helper()
	rules := json.RawMessage(`{"mode":"normal","abilities":true,"short_time":true}`)
	r, err := f.manager.Create("host", "调度", seats, true, rules, new(int64(55)))
	if err != nil {
		t.Fatal(err)
	}
	f.roomID = r.RoomID
	if _, err = f.manager.SetBots(r.RoomID, "host", seats-1); err != nil {
		t.Fatal(err)
	}
	if _, err = f.manager.Ready(r.RoomID, "host", true); err != nil {
		t.Fatal(err)
	}
	if _, err = f.manager.Start(r.RoomID, "host"); err != nil {
		t.Fatal(err)
	}
}

func (f *schedulerFixture) runBot(t *testing.T) {
	t.Helper()
	task := f.task
	if task == nil {
		t.Fatal("没有安排下一次 Bot 操作")
	}
	if d := task.due.Sub(f.clock.Now()); d > 0 {
		f.clock.Advance(d)
	}
	f.task = nil
	task.fire()
}

// 真实 Core：8 人局开局命莲寺轮会连续跨席询问，不能用回合拥有者替代答复者。
func TestSchedulerBotsWithoutHumanTimer(t *testing.T) {
	for _, seats := range []int{3, 8} {
		t.Run(fmt.Sprint(seats), func(t *testing.T) {
			f := newSchedulerFixture(t, core.New(core.Options{Logger: zap.NewNop()}), seats, -1, 1)
			var seq int64
			var owner string
			changes, bots, offTurn := 0, 0, 0
			for range 12 * seats {
				view, err := f.manager.State(f.roomID, "host", nil)
				if err != nil {
					t.Fatal(err)
				}
				var state core.DecisionState
				if err := json.Unmarshal(view.State, &state); err != nil {
					t.Fatal(err)
				}
				if seq != 0 && view.Seq != seq+1 {
					t.Fatalf("单步推进 %d → %d，turn=%+v pending=%s", seq, view.Seq, state.Turn, view.WaitingFor)
				}
				seq = view.Seq
				if owner != "" && owner != state.Turn.Player {
					changes++
				}
				owner = state.Turn.Player
				if changes >= seats || state.Result != nil {
					break
				}
				actor := view.WaitingFor
				if actor == "" {
					actor = owner
				}
				if actor != "host" {
					if owner != "" && actor != owner {
						offTurn++
					}
					bots++
					f.runBot(t)
					continue
				}
				f.tick(2 * time.Minute)
				if f.task != nil || view.Room.TurnDeadline != nil || f.room(t).Phase != api.PhaseRunning {
					t.Fatal("关闭计时后真人仍被托管")
				}
				var legal []json.RawMessage
				if json.Unmarshal(view.LegalActions, &legal) != nil || len(legal) == 0 {
					t.Fatalf("真人无动作：%s", view.LegalActions)
				}
				var ok bool
				err = f.manager.Action(t.Context(), f.roomID, "host", "step", legal[0], func(m api.ServerMessage) bool {
					ok = m.OK != nil && *m.OK
					return true
				})
				if err != nil || !ok {
					t.Fatalf("真人操作 %s 被拒：%v", legal[0], err)
				}
			}
			if changes < seats && f.room(t).Phase != api.PhaseFinished || bots < 2 || seats == 8 && offTurn < 2 {
				t.Fatalf("轮转不足：换手 %d，Bot %d，跨席 %d", changes, bots, offTurn)
			}
		})
	}
}

// 只编排调度所需的决策窗口。全部在同一 round，只有 turn_started 区分额外回合。
// 相邻的场所和攻击都接受 pass；这使迟到的 pass 真能误推进下一步。
type schedulerWindow struct {
	owner, pending string
	start, area    bool
}

type schedulerCore struct {
	windows  []schedulerWindow
	index    int
	fault    string
	attempts []string
	reads    int
	gameID   string
}

func (c *schedulerCore) DeleteGame(_ context.Context, id string) error {
	if c.gameID == id {
		c.gameID = ""
	}
	return nil
}

func (c *schedulerCore) Handle(_ context.Context, data []byte) ([]byte, error) {
	var req coreRequest
	var a core.LegalAction
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(req.Action, &a); err != nil {
		return nil, err
	}
	switch a.Type {
	case "create":
		if c.gameID != "" {
			return nil, errors.New("前一局尚未删除")
		}
		c.gameID, c.index = req.GameID, 0
		return json.Marshal(coreResponse{OK: true, RequestID: req.RequestID, State: json.RawMessage(`{"phase":"waiting"}`)})
	case "start":
	case "state":
		c.reads++
		if c.fault == "unavailable" {
			return nil, errors.New("暂时无法查询")
		}
	default:
		return nil, fmt.Errorf("非管理操作 %q", a.Type)
	}
	return c.outcome(req.RequestID)
}

func (c *schedulerCore) outcome(id string) ([]byte, error) {
	res := coreResponse{OK: true, Seq: int64(c.index + 1), RequestID: id}
	if c.index == len(c.windows) {
		res.State = json.RawMessage(`{"phase":"finished","result":{"reason":"boss_eliminated","winners":[{"player":"host"}]}}`)
		return json.Marshal(res)
	}
	w := c.windows[c.index]
	step := "attack"
	if w.area {
		step = "area"
	}
	res.State = json.RawMessage(fmt.Sprintf(`{"phase":"running","round":1,"turn":{"player":%q,"step":%q},"players":[{"id":"host","alive":true,"seat":0},{"id":"bot-1","alive":true,"seat":1},{"id":"bot-2","alive":true,"seat":2}]}`, w.owner, step))
	if w.start {
		res.Events = []json.RawMessage{json.RawMessage(fmt.Sprintf(`{"seq":%d,"type":"turn_started","visibility":"public","data":{"player":%q}}`, res.Seq, w.owner))}
	}
	if w.pending != "" {
		res.Pending = json.RawMessage(fmt.Sprintf(`{"player":%q,"kind":"yes_no","prompt_id":"pr-%d","options":[{"value":false}]}`, w.pending, c.index))
	}
	return json.Marshal(res)
}

func (c *schedulerCore) LegalActions(gameID, actor string) ([]core.LegalAction, error) {
	if gameID != c.gameID || c.index == len(c.windows) || c.fault == "empty" {
		return nil, nil
	}
	if c.fault == "enumeration" {
		return nil, errors.New("暂时无法枚举")
	}
	w := c.windows[c.index]
	if actor == w.pending {
		return []core.LegalAction{{Type: "respond", PromptID: fmt.Sprintf("pr-%d", c.index), Value: json.RawMessage(`false`)}}, nil
	}
	if w.pending != "" || actor != w.owner {
		return nil, nil
	}
	if w.area {
		return []core.LegalAction{{Type: "pass"}, {Type: "area"}}, nil
	}
	return []core.LegalAction{{Type: "pass"}}, nil
}

func (c *schedulerCore) HandlePlayer(_ context.Context, data []byte) ([]byte, error) {
	var req coreRequest
	var a core.LegalAction
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(req.Action, &a); err != nil {
		return nil, err
	}
	c.attempts = append(c.attempts, req.From+":"+a.Type)
	legal, err := c.LegalActions(req.GameID, req.From)
	if err != nil {
		return nil, err
	}
	valid := slices.ContainsFunc(legal, func(candidate core.LegalAction) bool {
		return candidate.Type == a.Type && candidate.PromptID == a.PromptID && string(candidate.Value) == string(a.Value)
	})
	if !valid || c.fault == "rejected" || c.fault == "first-rejected" && len(c.attempts) == 1 {
		return json.Marshal(coreResponse{RequestID: req.RequestID, Error: &coreError{Code: "ILLEGAL_ACTION", Message: "拒绝"}})
	}
	c.index++
	if c.fault == "lost" || c.fault == "unavailable" {
		return nil, errors.New("提交后响应丢失")
	}
	return c.outcome(req.RequestID)
}

func TestSchedulerTimeoutHandoff(t *testing.T) {
	c := &schedulerCore{windows: []schedulerWindow{
		{pending: "host"},
		{owner: "host", start: true},
		{owner: "bot-1", start: true},
		{owner: "bot-1", pending: "bot-2"},
		{owner: "bot-1", pending: "host"},
		{owner: "bot-1"},
		{owner: "host", start: true},
		{owner: "bot-2", start: true},
	}}
	f := newSchedulerFixture(t, c, 3, schedulerTimeout, 2)
	want := []string{"host:respond", "host:pass", "bot-1:pass", "bot-2:respond", "host:respond", "bot-1:pass", "host:pass"}
	for i, action := range want {
		if f.room(t).Phase != api.PhaseRunning {
			t.Fatalf("开局或别人的回合误记罚次：%v", c.attempts)
		}
		if action == "host:respond" || action == "host:pass" {
			if f.task != nil {
				t.Fatal("真人窗口不应有 Bot 任务")
			}
			f.tick(schedulerTimeout)
		} else {
			f.runBot(t)
		}
		if !slices.Equal(c.attempts, want[:i+1]) {
			t.Fatalf("第 %d 步后：%v", i+1, c.attempts)
		}
	}
	if r := f.room(t); r.Result == nil || r.Result.Conceder != "host" || r.Result.Cause != "timeout" || f.task != nil {
		t.Fatalf("本人第二次超时应认输且停止后续任务：%+v", r)
	}
}

func TestSchedulerExtraTurnStrikes(t *testing.T) {
	c := &schedulerCore{windows: []schedulerWindow{
		{owner: "host", start: true, area: true}, {owner: "host"},
		{owner: "host", start: true, area: true}, {owner: "host"},
	}}
	f := newSchedulerFixture(t, c, 3, schedulerTimeout, 2)
	f.tick(schedulerTimeout)
	f.tick(schedulerTimeout)
	if c.index != 2 || f.room(t).Phase != api.PhaseRunning {
		t.Fatalf("同回合两个步骤应只记一次：%v", c.attempts)
	}
	f.tick(schedulerTimeout)
	if r := f.room(t); c.index != 3 || r.Result == nil || r.Result.Conceder != "host" || r.Result.Cause != "timeout" {
		t.Fatalf("同轮额外回合未独立计次：%v %+v", c.attempts, r)
	}
}

func TestSchedulerNaturalWinBeatsConcession(t *testing.T) {
	c := &schedulerCore{windows: []schedulerWindow{{owner: "host", start: true}}}
	f := newSchedulerFixture(t, c, 3, schedulerTimeout, 1)
	mark := f.sink.window()
	f.tick(schedulerTimeout)
	r := f.room(t)
	if r.Phase != api.PhaseFinished || r.Result != nil || f.stateDeliveries(mark, "host") != 1 {
		t.Fatalf("同一步自然判胜不应被认输覆盖或重复推送：%+v", r)
	}
	for _, d := range f.sink.forPlayer(mark, "host") {
		if d.message.Type == api.MsgState {
			var state core.DecisionState
			if json.Unmarshal(d.message.State, &state) != nil || state.Result == nil || len(state.Result.Winners) != 1 || state.Result.Winners[0].Player != "host" {
				t.Fatalf("丢失自然胜者：%s", d.raw)
			}
		}
	}
}

func TestSchedulerHumanCommitsBeforeTimeout(t *testing.T) {
	c := &schedulerCore{windows: []schedulerWindow{{owner: "host", start: true, area: true}, {owner: "host"}}}
	f := newSchedulerFixture(t, c, 3, schedulerTimeout, 1)
	f.clock.Advance(schedulerTimeout - time.Nanosecond)
	// 真人已获成功回执时，旧时限的 Tick 与 state 分发争锁。下一步仍合法的 pass 不能被补打。
	var ticks sync.WaitGroup
	var accepted bool
	err := f.manager.Action(t.Context(), f.roomID, "host", "manual", json.RawMessage(`{"type":"pass"}`), func(m api.ServerMessage) bool {
		accepted = m.OK != nil && *m.OK
		now := f.clock.Advance(time.Nanosecond)
		ticks.Go(func() { f.manager.Tick(now) })
		return true
	})
	ticks.Wait()
	r := f.room(t)
	if err != nil || !accepted || !slices.Equal(c.attempts, []string{"host:pass"}) || r.Phase != api.PhaseRunning || r.TurnDeadline == nil || !r.TurnDeadline.After(f.clock.Now()) {
		t.Fatalf("旧窗口误推进下一步：%v %v %+v", err, c.attempts, r)
	}
}

func TestSchedulerRejectedVersusLostResponse(t *testing.T) {
	for _, fault := range []string{"first-rejected", "lost"} {
		t.Run(fault, func(t *testing.T) {
			c := &schedulerCore{fault: fault, windows: []schedulerWindow{{owner: "host", start: true, area: true}, {owner: "host"}}}
			f := newSchedulerFixture(t, c, 3, schedulerTimeout, 2)
			mark := f.sink.window()
			f.tick(schedulerTimeout)
			want := []string{"host:pass", "host:area"}
			if fault == "lost" {
				want = want[:1]
				if c.reads == 0 {
					t.Fatal("响应丢失未查询权威状态")
				}
			}
			if !slices.Equal(c.attempts, want) || c.index != 1 || f.stateDeliveries(mark, "host") != 1 {
				t.Fatalf("只可在明确拒绝后换候选，且应发布一次新状态：%v，提交 %d", c.attempts, c.index)
			}
			f.tick(time.Nanosecond)
			if !slices.Equal(c.attempts, want) || f.room(t).Phase != api.PhaseRunning {
				t.Fatalf("新窗口立即重试了旧动作：%v", c.attempts)
			}
		})
	}
}

func TestSchedulerReconcilesBeforeResuming(t *testing.T) {
	c := &schedulerCore{fault: "unavailable", windows: []schedulerWindow{
		{owner: "bot-1", start: true, area: true}, {owner: "bot-1"}, {owner: "host", start: true},
	}}
	f := newSchedulerFixture(t, c, 3, -1, 1)
	mark := f.sink.window()
	f.runBot(t)
	if c.reads != 1 || c.index != 1 || len(c.attempts) != 1 || f.task != nil || f.stateDeliveries(mark, "host") != 0 {
		t.Fatalf("状态未知时应停止提交：%v，查询 %d", c.attempts, c.reads)
	}
	f.tick(time.Second)
	if c.reads != 2 || len(c.attempts) != 1 || f.task != nil {
		t.Fatalf("不可用时每 Tick 只能补查一次：%v，查询 %d", c.attempts, c.reads)
	}
	c.fault = ""
	f.tick(time.Second)
	if f.stateDeliveries(mark, "host") != 1 || len(c.attempts) != 1 {
		t.Fatal("恢复时应先发布已提交的状态，而非重放动作")
	}
	f.runBot(t)
	if c.index != 2 || len(c.attempts) != 2 || f.room(t).TurnPlayer != "host" {
		t.Fatalf("未从新窗口继续：%v", c.attempts)
	}
}

func TestSchedulerFailedTimeoutGrantsFullDeadline(t *testing.T) {
	for _, fault := range []string{"rejected", "enumeration", "empty"} {
		t.Run(fault, func(t *testing.T) {
			c := &schedulerCore{fault: fault, windows: []schedulerWindow{{owner: "host", start: true, area: true}, {owner: "host"}}}
			f := newSchedulerFixture(t, c, 3, schedulerTimeout, 1)
			f.tick(schedulerTimeout)
			r := f.room(t)
			if r.Result != nil || c.index != 0 || r.TurnDeadline == nil || !r.TurnDeadline.Equal(f.clock.Now().Add(schedulerTimeout)) {
				t.Fatalf("代打失败不应处罚且应重新给足时限：%+v", r)
			}
			c.fault = ""
			attempts := len(c.attempts)
			f.tick(schedulerTimeout - time.Nanosecond)
			if len(c.attempts) != attempts {
				t.Fatalf("未满新时限就重试：%v", c.attempts)
			}
			f.tick(time.Nanosecond)
			if r := f.room(t); c.index != 1 || r.Result == nil || r.Result.Conceder != "host" {
				t.Fatalf("恢复后才应计罚：%v %+v", c.attempts, r)
			}
		})
	}
}

func TestSchedulerBotRetryRequiresTick(t *testing.T) {
	for _, fault := range []string{"rejected", "enumeration", "empty"} {
		t.Run(fault, func(t *testing.T) {
			c := &schedulerCore{fault: fault, windows: []schedulerWindow{{owner: "bot-1", start: true, area: true}, {owner: "host", start: true}}}
			f := newSchedulerFixture(t, c, 3, -1, 1)
			f.runBot(t)
			want := 0
			if fault == "rejected" {
				want = 2
			}
			if f.task != nil || len(c.attempts) != want || c.index != 0 {
				t.Fatalf("失败后不应自行循环：%v", c.attempts)
			}
			c.fault = ""
			f.tick(time.Second)
			f.tick(time.Second)
			f.runBot(t)
			if f.task != nil || len(c.attempts) != want+1 || c.index != 1 || f.room(t).TurnPlayer != "host" {
				t.Fatalf("后续 Tick 应只恢复一步：%v", c.attempts)
			}
		})
	}
}

func TestSchedulerLateTaskAfterRetirement(t *testing.T) {
	for _, reason := range []string{"leave", "expiry", "close"} {
		t.Run(reason, func(t *testing.T) {
			c := &schedulerCore{windows: []schedulerWindow{{owner: "bot-1", start: true}, {owner: "host", start: true}}}
			f := newSchedulerFixture(t, c, 3, -1, 1)
			old := f.task
			if old == nil {
				t.Fatal("开局未安排 Bot")
			}
			switch reason {
			case "leave":
				if _, err := f.manager.Leave(f.roomID, "host"); err != nil {
					t.Fatal(err)
				}
			case "expiry":
				f.tick(24 * time.Hour)
			case "close":
				f.manager.Close()
			}
			if f.task != nil {
				t.Fatal("旧任务未同步取消")
			}
			if reason != "close" {
				f.start(t, 3)
			}
			next, mark := f.task, f.sink.window()
			f.clock.Advance(time.Second)
			old.fire()
			if reason == "close" {
				f.tick(time.Second)
			}
			if len(c.attempts) != 0 || f.sink.window() != mark || f.task != next {
				t.Fatalf("迟到任务干扰新房或停服后提交：%v", c.attempts)
			}
			if reason != "close" {
				f.runBot(t)
				if c.index != 1 || f.room(t).TurnPlayer != "host" {
					t.Fatalf("新房任务被取消：%v", c.attempts)
				}
			}
		})
	}
}

func TestSchedulerLongBotChain(t *testing.T) {
	const steps = 257
	c := &schedulerCore{windows: make([]schedulerWindow, steps+1)}
	for i := range steps {
		c.windows[i] = schedulerWindow{owner: fmt.Sprintf("bot-%d", 1+i%2), start: true}
	}
	c.windows[steps] = schedulerWindow{owner: "host", start: true}
	f := newSchedulerFixture(t, c, 3, -1, 1)
	for i := range steps {
		f.runBot(t)
		if c.index != i+1 || len(c.attempts) != i+1 {
			t.Fatalf("第 %d 次回调后提交 %d 次，尝试 %d 次", i+1, c.index, len(c.attempts))
		}
	}
	if f.task != nil || f.room(t).TurnPlayer != "host" {
		t.Fatal("长链没有交还真人")
	}
}
