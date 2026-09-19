package room

import (
	"encoding/json"
	"testing"
	"time"
)

// 本文件验收「回合超时替玩家代打」的候选动作与失败策略。
//
// 背景：攻击步骤原先只代打 pass，但持有「火の鳥」或公开身份后的琪露诺**只要有可能就必须攻击**，
// Core 会拒绝 pass；代打失败却照样记了玩家一次超时，连续几轮就把玩家判认输 ——
// 相当于「因为服务器不会打，判玩家输」。现在改为依次尝试候选动作，只有真正打出动作才记超时。

// TestAutoActionsAttackStepListsAttackFallbacks 覆盖攻击步骤的候选：先放弃，再逐个攻击其他存活玩家。
func TestAutoActionsAttackStepListsAttackFallbacks(t *testing.T) {
	created := &room{
		turnPlayer:   "p-1",
		turnStep:     "attack",
		alivePlayers: []string{"p-1", "p-2", "p-3"},
	}

	actions := created.autoActions()
	if len(actions) != 3 {
		t.Fatalf("候选数 = %d, want 3（pass + 两个目标）：%v", len(actions), actions)
	}
	if got := string(actions[0]); got != `{"type":"pass"}` {
		t.Errorf("第一个候选 = %s, want pass（能放弃就先放弃）", got)
	}

	targets := make(map[string]bool)
	for _, action := range actions[1:] {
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
		if parsed.Targets[0] == "p-1" {
			t.Errorf("候选打到了行动者自己：%s", action)
		}
		targets[parsed.Targets[0]] = true
	}
	if !targets["p-2"] || !targets["p-3"] {
		t.Errorf("目标集 = %v, want 含 p-2 与 p-3（跳过行动者自己）", targets)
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
