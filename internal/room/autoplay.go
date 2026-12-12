package room

import (
	"encoding/json"
	"fmt"

	core "touranki-core"
)

// observe 只消费新增批次；私下展示的角色绝不进入其他席位的记忆。
func (r *room) observe(o outcome) {
	extra := ""
	for i := len(o.events) - 1; i >= 0; i-- {
		if o.events[i].seq <= r.lastOutcome.seq {
			o.events = o.events[i+1:]
			break
		}
	}
	for _, event := range o.events {
		var e struct {
			Type string `json:"type"`
			Data struct {
				Player string `json:"player"`
				By     string `json:"by"`
				Cause  string `json:"cause"`
				Role   string `json:"role"`
				Amount *int   `json:"amount"`
			} `json:"data"`
		}
		if json.Unmarshal(event.raw, &e) != nil {
			continue
		}
		data := e.Data
		if e.Type == "extra_turn" && event.visibility == "public" && data.Amount == nil {
			extra = data.Player
			continue
		}
		for i := range r.members {
			m := &r.members[i]
			if event.visibility != "public" && !contains(event.to, m.playerID) {
				continue
			}
			memory := &m.memory
			switch e.Type {
			case "turn_started":
				memory.ExtraTurn = extra != "" && extra == data.Player
			case "revealed":
				if data.Role != "" {
					if memory.Roles == nil {
						memory.Roles = make(map[string]string)
					}
					memory.Roles[data.Player] = data.Role
				}
			case "died":
				memory.Deaths++
				if data.Cause == "attack" && data.By != "" && data.Player != data.By {
					if memory.Kills == nil {
						memory.Kills = make(map[string]int)
					}
					memory.Kills[data.By]++
				}
			}
		}
		if e.Type == "turn_started" {
			r.turnNo++
			extra = ""
		}
	}
}

type candidates struct {
	legal []core.LegalAction
	order []int
}

// 调用方持房间锁，选项、视图和记忆均属于同一个决策窗口。
func (m *Manager) candidates(r *room, actor string, mode core.AutomationMode) (candidates, error) {
	member, ok := r.memberOf(actor)
	if !ok {
		return candidates{}, nil
	}
	legal, err := m.legalFor(r, actor)
	if err != nil || len(legal) == 0 {
		return candidates{}, err
	}
	o := &r.lastOutcome
	v := core.DecisionView{PlayerID: actor, Seq: r.seq, Legal: legal, Memory: member.memory}
	if err := json.Unmarshal(o.state, &v.State); err != nil {
		return candidates{}, fmt.Errorf("room: decision state: %w", err)
	}
	if raw := o.views[actor].Private; len(raw) > 0 {
		if err := json.Unmarshal(raw, &v.Private); err != nil {
			return candidates{}, fmt.Errorf("room: decision private: %w", err)
		}
	}
	if raw := pendingFor(*o, actor); len(raw) > 0 {
		if err := json.Unmarshal(raw, &v.Pending); err != nil {
			return candidates{}, fmt.Errorf("room: decision prompt: %w", err)
		}
	}
	if err := json.Unmarshal(r.ruleset, &v.Ruleset); err != nil {
		return candidates{}, fmt.Errorf("room: decision rules: %w", err)
	}
	return candidates{legal: legal, order: m.policy.Rank(v, mode)}, nil
}
