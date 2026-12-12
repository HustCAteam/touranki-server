package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.uber.org/zap"

	"touranki-server/internal/api"
	"touranki-server/internal/config"
	"touranki-server/internal/room"
)

// 本文件是端到端验收：真 HTTP + 真 WebSocket + 真 Core，走完「开会话 → 建房 → 开局 →
// 行动 → 断线补齐」，并逐步断言隐藏信息只到本人（docs/server.md）。

const e2eTimeout = 15 * time.Second

func testServer(t *testing.T, cfg config.Config) (string, *room.Manager) {
	t.Helper()
	handler, hub, rooms := build(cfg, zap.NewNop())
	server := httptest.NewServer(handler)
	t.Cleanup(func() {
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
		defer cancel()
		if httpErr, wsErr := shutdown(ctx, server.Config, hub, rooms); httpErr != nil || wsErr != nil {
			t.Errorf("shutdown failed: http=%v websocket=%v", httpErr, wsErr)
		}
	})
	return server.URL, rooms
}

type testClient struct {
	t     *testing.T
	base  string
	token string
	id    string
}

func newTestClient(t *testing.T, base, name string) *testClient {
	t.Helper()
	client := &testClient{t: t, base: base}
	var payload struct {
		OK   bool `json:"ok"`
		Data struct {
			PlayerID string `json:"player_id"`
			Token    string `json:"token"`
		} `json:"data"`
	}
	client.do(http.MethodPost, "/api/v1/sessions", "", map[string]any{"name": name}, &payload, http.StatusOK)
	if !payload.OK || payload.Data.Token == "" || payload.Data.PlayerID == "" {
		t.Fatalf("session creation returned %+v", payload)
	}
	client.token = payload.Data.Token
	client.id = payload.Data.PlayerID
	return client
}

// do 发起一次 REST 调用，要求状态码匹配并把响应信封解进 out。
func (c *testClient) do(method, path, token string, body any, out any, wantStatus int) {
	c.t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			c.t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, c.base+path, reader)
	if err != nil {
		c.t.Fatalf("new request: %v", err)
	}
	request.Header.Set("content-type", "application/json")
	if token != "" {
		request.Header.Set("authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		c.t.Fatalf("read body: %v", err)
	}
	if response.StatusCode != wantStatus {
		c.t.Fatalf("%s %s: status %d, want %d, body %s", method, path, response.StatusCode, wantStatus, payload)
	}
	if out == nil {
		return
	}
	if err := json.Unmarshal(payload, out); err != nil {
		c.t.Fatalf("%s %s: decode %s: %v", method, path, payload, err)
	}
}

type roomPayload struct {
	OK   bool     `json:"ok"`
	Data api.Room `json:"data"`
}

type wsClient struct {
	t    *testing.T
	conn *websocket.Conn
	ctx  context.Context
}

func (c *testClient) dialWS() *wsClient {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), e2eTimeout)
	c.t.Cleanup(cancel)
	url := "ws" + strings.TrimPrefix(c.base, "http") + "/api/v1/ws"
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		c.t.Fatalf("dial websocket: %v", err)
	}
	c.t.Cleanup(func() { _ = conn.CloseNow() })

	client := &wsClient{t: c.t, conn: conn, ctx: ctx}
	client.send(map[string]any{"type": api.MsgAuth, "token": c.token})
	welcome := client.expect(api.MsgWelcome)
	if welcome.FrontendProtocol != api.FrontendProtocol || welcome.PlayerID != c.id {
		c.t.Fatalf("unexpected welcome for %s: %+v", c.id, welcome)
	}
	return client
}

func (c *wsClient) send(message any) {
	c.t.Helper()
	encoded, err := json.Marshal(message)
	if err != nil {
		c.t.Fatalf("marshal ws message: %v", err)
	}
	if err := c.conn.Write(c.ctx, websocket.MessageText, encoded); err != nil {
		c.t.Fatalf("write ws message: %v", err)
	}
}

// 首帧必须是 welcome；之后只忽略异步房间快照，不跳过意外的回执或状态。
func (c *wsClient) expect(want string) api.ServerMessage {
	c.t.Helper()
	for {
		_, data, err := c.conn.Read(c.ctx)
		if err != nil {
			c.t.Fatalf("waiting for %s: %v", want, err)
		}
		var message api.ServerMessage
		if err := json.Unmarshal(data, &message); err != nil {
			c.t.Fatalf("decode ws message: %v", err)
		}
		if message.Type == want {
			return message
		}
		if want == api.MsgWelcome || message.Type != api.MsgRoom {
			c.t.Fatalf("want %s, received %s", want, data)
		}
	}
}

func (c *wsClient) expectClose(code websocket.StatusCode) {
	c.t.Helper()
	for {
		_, data, err := c.conn.Read(c.ctx)
		if err != nil {
			if websocket.CloseStatus(err) != code {
				c.t.Fatalf("want close %d, got %v", code, err)
			}
			return
		}
		var message api.ServerMessage
		if err := json.Unmarshal(data, &message); err != nil || message.Type != api.MsgRoom {
			c.t.Fatalf("unexpected message before close %d: %s", code, data)
		}
	}
}

func (c *wsClient) action(requestID string, action any, wantOK bool) *api.Error {
	c.t.Helper()
	c.send(map[string]any{"type": api.MsgAction, "request_id": requestID, "action": action})
	response := c.expect(api.MsgResponse)
	if response.RequestID != requestID || response.OK == nil || *response.OK != wantOK || (response.Error == nil) != wantOK {
		c.t.Fatalf("unexpected response to %q: %+v", requestID, response)
	}
	return response.Error
}

func roleCardID(t *testing.T, message api.ServerMessage) string {
	t.Helper()
	if message.Type != api.MsgState || message.Private == nil {
		return ""
	}
	var view struct {
		RoleCard struct {
			ID string `json:"id"`
		} `json:"role_card"`
	}
	if err := json.Unmarshal(message.Private, &view); err != nil {
		t.Fatalf("decode private view %s: %v", message.Private, err)
	}
	return view.RoleCard.ID
}

type testGame struct {
	rooms       *room.Manager
	room        api.Room
	host, actor *testClient
	clients     map[string]*wsClient
	dealt       map[string]string
	seq         int64
}

// startGame 用三个真人连接完成开局落位，停在先手可掷骰移动的窗口。
func startGame(t *testing.T, cfg config.Config) testGame {
	t.Helper()
	base, rooms := testServer(t, cfg)
	host := newTestClient(t, base, "灵梦控")
	second := newTestClient(t, base, "紫控")
	third := newTestClient(t, base, "路人")

	var created roomPayload
	host.do(http.MethodPost, "/api/v1/rooms", host.token, map[string]any{
		"name":        "端到端测试局",
		"max_players": 3,
		"ruleset":     map[string]any{"mode": "basic"},
		"seed":        7,
	}, &created, http.StatusOK)
	roomID := created.Data.RoomID
	if created.Data.Phase != api.PhaseWaiting || !created.Data.Seeded || created.Data.ExpiresAt.Sub(created.Data.CreatedAt) != 24*time.Hour {
		t.Fatalf("unexpected waiting room: %+v", created.Data)
	}

	for _, client := range []*testClient{second, third} {
		var joined roomPayload
		client.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/join", client.token, nil, &joined, http.StatusOK)
		if len(joined.Data.Players) < 2 {
			t.Fatalf("join did not grow the roster: %+v", joined.Data.Players)
		}
	}

	// 未鉴权与越权访问必须被拒。
	host.do(http.MethodGet, "/api/v1/rooms/"+roomID, "", nil, nil, http.StatusUnauthorized)
	second.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/start", second.token, nil, nil, http.StatusForbidden)
	// 准备流程：全员就绪前房主不能开局（409 ROOM_NOT_READY）。
	host.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/start", host.token, nil, nil, http.StatusConflict)
	readyPlayers := 0
	for _, client := range []*testClient{host, second, third} {
		var ready roomPayload
		client.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/ready", client.token, map[string]any{"ready": true}, &ready, http.StatusOK)
		readyPlayers = 0
		for _, player := range ready.Data.Players {
			if player.Ready {
				readyPlayers++
			}
		}
	}
	if readyPlayers != 3 {
		t.Fatalf("ready players = %d, want 3", readyPlayers)
	}

	clients := map[string]*wsClient{}
	for _, client := range []*testClient{host, second, third} {
		socket := client.dialWS()
		waiting := socket.expect(api.MsgState)
		if roleCardID(t, waiting) != "" || string(waiting.LegalActions) != "[]" {
			t.Fatalf("unexpected waiting view: %+v", waiting)
		}
		clients[client.id] = socket
	}

	var started roomPayload
	host.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/start", host.token, nil, &started, http.StatusOK)
	if started.Data.Phase != api.PhaseRunning || started.Data.GameID == nil ||
		started.Data.StartedAt == nil || started.Data.ExpiresAt.Sub(*started.Data.StartedAt) != 24*time.Hour {
		t.Fatalf("start did not switch the room to running: %+v", started.Data)
	}

	// 每人只应看到自己的角色卡。Core 可能在正式回合前要求一个或多个玩家选择起始场所，
	// 因此保存每名收件人的最新状态，并只提交 Core 枚举的合法动作来推进开局。
	dealt := map[string]string{}
	latest := map[string]api.ServerMessage{}
	for id, client := range clients {
		state := client.expect(api.MsgState)
		card := roleCardID(t, state)
		if card == "" || state.Seq == nil {
			t.Fatalf("missing role or seq for %s: %+v", id, state)
		}
		dealt[id] = card
		latest[id] = state
		var events []struct {
			Seq int64 `json:"seq"`
		}
		if err := json.Unmarshal(state.Events, &events); err != nil || len(events) < 2 {
			t.Fatalf("missing game start and placement events: %s", state.Events)
		}
		for _, event := range events {
			if event.Seq != *state.Seq {
				t.Fatalf("unexpected start event seq %d, want %d", event.Seq, *state.Seq)
			}
		}
	}
	seen := map[string]string{}
	for id, card := range dealt {
		if other, clash := seen[card]; clash {
			t.Fatalf("role %s dealt to both %s and %s", card, id, other)
		}
		seen[card] = id
	}
	for id, state := range latest {
		text, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		for otherID, card := range dealt {
			if otherID == id {
				continue
			}
			if bytes.Contains(text, []byte(`"`+card+`"`)) {
				t.Errorf("player %s received %s's role card (%s) over the wire", id, otherID, card)
			}
		}
	}

	type actionView struct {
		Type  string          `json:"type"`
		Mode  string          `json:"mode"`
		Value json.RawMessage `json:"value"`
	}
	turnOwner := ""
	readyToMove := false
	for guard := range 16 {
		var selected json.RawMessage
		selectedBy := ""
		bestPriority := 3
		for id, current := range latest {
			var public struct {
				Turn struct {
					Player string `json:"player"`
				} `json:"turn"`
			}
			if err := json.Unmarshal(current.State, &public); err != nil {
				t.Fatalf("decode public state: %v", err)
			}
			if public.Turn.Player != "" {
				turnOwner = public.Turn.Player
			}

			var legal []json.RawMessage
			if len(current.LegalActions) > 0 && string(current.LegalActions) != "null" {
				if err := json.Unmarshal(current.LegalActions, &legal); err != nil {
					t.Fatalf("decode legal_actions for %s: %v", id, err)
				}
			}
			for _, raw := range legal {
				var action actionView
				if err := json.Unmarshal(raw, &action); err != nil {
					t.Fatalf("decode legal action %s: %v", raw, err)
				}
				if action.Type == "move" && action.Mode == "dice" {
					readyToMove = true
					continue
				}
				priority := 2
				if action.Type == "pass" {
					priority = 0
				} else if action.Type == "respond" && string(action.Value) == "false" {
					priority = 1
				}
				if priority < bestPriority {
					selected, selectedBy, bestPriority = raw, id, priority
				}
			}
		}
		if readyToMove {
			break
		}
		if selectedBy == "" {
			t.Fatalf("opening did not expose a legal action: %+v", latest)
		}

		requestID := fmt.Sprintf("opening-%d", guard)
		clients[selectedBy].action(requestID, selected, true)
		for id, client := range clients {
			latest[id] = client.expect(api.MsgState)
		}
	}
	for _, player := range []*testClient{host, second, third} {
		if readyToMove && player.id == turnOwner && latest[turnOwner].Seq != nil {
			return testGame{rooms: rooms, room: started.Data, host: host, actor: player,
				clients: clients, dealt: dealt, seq: *latest[turnOwner].Seq}
		}
	}
	t.Fatalf("core named %q as the first player without a valid view", turnOwner)
	return testGame{}
}

// TestFullGameOverRealSockets 验证动作权限、回执和按收件人补齐的真实协议。
func TestFullGameOverRealSockets(t *testing.T) {
	game := startGame(t, config.Config{TurnTimeout: 0})
	if game.room.TurnDeadline != nil {
		t.Fatalf("disabled timer still has a deadline: %v", game.room.TurnDeadline)
	}
	game.rooms.Tick(time.Now().Add(time.Hour))
	actor := game.clients[game.actor.id]
	var other string
	for id := range game.clients {
		if id != game.actor.id {
			other = id
			break
		}
	}
	for _, tc := range []struct {
		id     string
		action map[string]any
	}{
		{"create", map[string]any{"type": "create", "players": []map[string]string{{"id": "a"}, {"id": "b"}, {"id": "c"}}}},
		{"start", map[string]any{"type": "start"}},
		{"state", map[string]any{"type": "state", "viewer": other}},
		{"abort", map[string]any{"type": "abort"}},
		{"viewer", map[string]any{"type": "move", "mode": "dice", "viewer": other}},
		{"cursor", map[string]any{"type": "move", "mode": "dice", "since_seq": -1}},
		{"fraction", map[string]any{"type": "respond", "prompt_id": "p", "value": map[string]any{"die": "d4", "face": 1.5}}},
	} {
		rejected := actor.action("forged-"+tc.id, tc.action, false)
		if rejected.Code == api.CodeInternal || tc.id == "fraction" && rejected.Code != "BAD_REQUEST" {
			t.Fatalf("unexpected rejection for %s: %v", tc.id, rejected)
		}
	}
	// 只有合法移动能推进序号。其它人收到的第一条游戏消息必须是这一步的 state。
	actor.action("c-1", map[string]any{"type": "move", "mode": "dice"}, true)
	seq := game.seq + 1
	var live json.RawMessage
	for id, client := range game.clients {
		state := client.expect(api.MsgState)
		if state.Seq == nil || *state.Seq != seq || roleCardID(t, state) != game.dealt[id] {
			t.Fatalf("unexpected state for %s: %+v", id, state)
		}
		if id == game.actor.id {
			live = state.Events
		}
	}
	if !bytes.Contains(live, []byte(`"dice_rolled"`)) {
		t.Fatalf("missing movement dice: %s", live)
	}

	// 实际换连接；首帧 welcome 后自动补发的状态不带历史，再显式同步增量。
	reconnected := game.actor.dialWS()
	initial := reconnected.expect(api.MsgState)
	if initial.Seq == nil || *initial.Seq != seq || len(initial.Events) != 0 {
		t.Fatalf("bad reconnect state: %+v", initial)
	}
	reconnected.send(map[string]any{"type": api.MsgSync, "since_seq": game.seq})
	synced := reconnected.expect(api.MsgState)
	if synced.Seq == nil || *synced.Seq != seq || roleCardID(t, synced) != game.dealt[game.actor.id] {
		t.Fatalf("bad synced state: %+v", synced)
	}
	replay := reconnected.expect(api.MsgEvents)
	if !bytes.Equal(replay.Events, live) {
		t.Fatalf("sync events %s differ from live %s", replay.Events, live)
	}

	// HTTP 侧的状态查询同样只返回请求者自己的私有信息。
	host := game.host
	path := "/api/v1/rooms/" + game.room.RoomID + "/state"
	var view struct {
		Data api.RoomState `json:"data"`
	}
	host.do(http.MethodGet, path, host.token, nil, &view, http.StatusOK)
	if view.Data.Seq != seq || len(view.Data.Events) != 0 || !bytes.Contains(view.Data.Private, []byte(`"`+game.dealt[host.id]+`"`)) {
		t.Fatalf("bad HTTP snapshot: %+v", view.Data)
	}
	for otherID, card := range game.dealt {
		if otherID != host.id && bytes.Contains(view.Data.Private, []byte(`"`+card+`"`)) {
			t.Errorf("HTTP state for %s leaked %s's role card", host.id, otherID)
		}
	}
	host.do(http.MethodGet, path+"?since_seq=%zz", host.token, nil, nil, http.StatusBadRequest)
}

func TestExpiryKeepsSession(t *testing.T) {
	game := startGame(t, config.Config{TurnTimeout: 0})
	game.rooms.Tick(game.room.ExpiresAt)
	for _, socket := range game.clients {
		socket.expectClose(api.CloseRoomExpired)
	}
	host := game.host
	reconnected := host.dialWS()
	for _, suffix := range []string{"", "/state"} {
		var result api.Envelope
		host.do(http.MethodGet, "/api/v1/rooms/"+game.room.RoomID+suffix, host.token, nil, &result, http.StatusNotFound)
		if result.OK || result.Error == nil || result.Error.Code != api.CodeRoomNotFound {
			t.Fatalf("expired room: %+v", result)
		}
	}
	for _, kind := range []string{api.MsgAction, api.MsgSync} {
		requestID := "expired-" + kind
		message := api.ClientMessage{Type: kind, RequestID: requestID}
		if kind == api.MsgAction {
			message.Action = json.RawMessage(`{"type":"pass"}`)
		}
		reconnected.send(message)
		reply := reconnected.expect(api.MsgError)
		if reply.RequestID != requestID || reply.Error == nil || reply.Error.Code != api.CodeNotInRoom {
			t.Fatalf("wrong error for %s: %+v", requestID, reply)
		}
	}
	var created roomPayload
	host.do(http.MethodPost, "/api/v1/rooms", host.token, map[string]any{"name": "下一局", "max_players": 3}, &created, http.StatusOK)
	if created.Data.HostPlayerID != host.id || created.Data.Seeded {
		t.Fatalf("unexpected replacement room: %+v", created.Data)
	}
	reconnected.send(api.ClientMessage{Type: api.MsgPing})
	reconnected.expect(api.MsgPong)
}

func TestNaturalSettlementIsReadOnly(t *testing.T) {
	game := startGame(t, config.Config{})
	// 真正走到 Core 终局：跳过场所，能攻击就攻击；移动询问选一个合法落点。
	actor := game.actor.id
	action := json.RawMessage(`{"type":"move","mode":"dice"}`)
	for step := range 300 {
		game.clients[actor].action(fmt.Sprintf("play-%d", step), action, true)
		actor, action = "", nil
		for id, client := range game.clients {
			state := client.expect(api.MsgState)
			var legal []json.RawMessage
			if err := json.Unmarshal(state.LegalActions, &legal); err != nil {
				t.Fatalf("bad legal actions for %s: %v", id, err)
			}
			for _, candidate := range legal {
				var move struct {
					Type string `json:"type"`
				}
				if err := json.Unmarshal(candidate, &move); err != nil {
					t.Fatal(err)
				}
				switch move.Type {
				case "move", "attack", "respond", "pass":
					actor, action = id, candidate
				}
				if actor == id {
					break
				}
			}
		}
		if actor == "" {
			checkSettlement(t, game, false)
			return
		}
	}
	t.Fatal("did not reach settlement")
}

func TestConcessionIsReadOnly(t *testing.T) {
	game := startGame(t, config.Config{TurnTimeout: time.Minute, TimeoutStrikes: 1})
	game.rooms.Tick(time.Now().Add(time.Hour))
	checkSettlement(t, game, true)
}

func checkSettlement(t *testing.T, game testGame, conceded bool) {
	t.Helper()
	actor := game.actor
	path := "/api/v1/rooms/" + game.room.RoomID + "/state"
	var view struct {
		Data api.RoomState `json:"data"`
	}
	actor.do(http.MethodGet, path, actor.token, nil, &view, http.StatusOK)
	state := view.Data
	if state.Room == nil || state.Room.Phase != api.PhaseFinished || string(state.LegalActions) != "[]" {
		t.Fatalf("expected a read-only settlement: %+v", state)
	}
	var public struct {
		Result *struct {
			Winners []json.RawMessage `json:"winners"`
		} `json:"result"`
		Players []struct {
			ID   string `json:"id"`
			Role struct {
				ID string `json:"id"`
			} `json:"role"`
		} `json:"players"`
	}
	if err := json.Unmarshal(state.State, &public); err != nil || len(public.Players) != len(game.dealt) {
		t.Fatalf("bad settlement: %s", state.State)
	}
	if conceded {
		result := state.Room.Result
		if result == nil || result.Conceder != actor.id || result.Cause != "timeout" || public.Result != nil {
			t.Fatalf("expected a timeout concession: %+v", state)
		}
	} else if public.Result == nil || len(public.Result.Winners) == 0 || state.Room.Result != nil {
		t.Fatalf("missing natural winners: %+v", state)
	}
	for _, p := range public.Players {
		if p.Role.ID == "" || p.Role.ID != game.dealt[p.ID] {
			t.Fatalf("settlement gave %s role %s, want %s", p.ID, p.Role.ID, game.dealt[p.ID])
		}
	}
	reconnected := actor.dialWS()
	initial := reconnected.expect(api.MsgState)
	if string(initial.LegalActions) != "[]" || initial.WaitingFor != "" || string(initial.Pending) != "null" {
		t.Fatalf("finished game is actionable: %+v", initial)
	}
	err := reconnected.action("after-settlement", map[string]any{"type": "pass"}, false)
	if err.Code != api.CodeForbidden {
		t.Fatalf("expected phase rejection, got %v", err)
	}
	reconnected.send(api.ClientMessage{Type: api.MsgSync})
	after := reconnected.expect(api.MsgState)
	if after.Seq == nil || *after.Seq != state.Seq || !bytes.Equal(after.State, state.State) {
		t.Fatalf("post-settlement action mutated state: %+v", after)
	}
}

func TestShutdownDrainsHTTPAndWebSocketTogether(t *testing.T) {
	handler, hub, rooms := build(config.Config{}, zap.NewNop())
	inFlight, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/version" {
			close(inFlight)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), e2eTimeout)
	defer cancel()
	socket := newTestClient(t, server.URL, "联机").dialWS()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v1/version", nil)
	if err != nil {
		t.Fatal(err)
	}
	response := make(chan error, 1)
	go func() {
		res, err := server.Client().Do(request)
		if err == nil {
			defer res.Body.Close()
			if res.StatusCode != http.StatusOK {
				err = fmt.Errorf("version: %s", res.Status)
			}
		}
		response <- err
	}()
	select {
	case <-inFlight:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	draining, done := make(chan struct{}), make(chan error, 1)
	server.Config.RegisterOnShutdown(func() { close(draining) })
	go func() {
		done <- errors.Join(shutdown(ctx, server.Config, hub, rooms))
	}()
	// 不先释放 HTTP 请求；HTTP 和 WS 都必须已开始关闭。
	select {
	case <-draining:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	socket.expectClose(websocket.StatusGoingAway)
	close(release)
	if err := <-response; err != nil {
		t.Errorf("in-flight HTTP: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

// TestWebSocketRejectsUnauthenticated 断言 bad first message 会以 4001 关闭连接。
func TestWebSocketRejectsUnauthenticated(t *testing.T) {
	base, _ := testServer(t, config.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
	defer cancel()
	url := "ws" + strings.TrimPrefix(base, "http") + "/api/v1/ws"
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"type":"auth","token":"tk_bogus"}`)); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, _, err = conn.Read(ctx)
	var closeError websocket.CloseError
	if !errors.As(err, &closeError) {
		t.Fatalf("expected a close error, got %v", err)
	}
	if closeError.Code != api.CloseUnauthorized {
		t.Errorf("close code = %d, want %d", closeError.Code, api.CloseUnauthorized)
	}
}
