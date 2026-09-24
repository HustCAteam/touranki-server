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
)

// 本文件是端到端验收：真 HTTP + 真 WebSocket + 真 Core，走完「开会话 → 建房 → 开局 →
// 行动 → 断线补齐」，并逐步断言隐藏信息只到本人（docs/server.md）。

const e2eTimeout = 15 * time.Second

type testClient struct {
	t     *testing.T
	base  string
	token string
	id    string
	name  string
}

func newTestClient(t *testing.T, base, name string) *testClient {
	t.Helper()
	client := &testClient{t: t, base: base, name: name}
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

// do 发起一次 REST 调用，要求状态码匹配并把 data 解进 out。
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

// wsClient 是一个已鉴权的实时连接。
//
// 注意事项：coder/websocket 的 Read 在被 context 取消时会关闭底层连接，因此测试里
// 不能用「短超时 Read」轮询消息 —— 只能由一个读取协程持续 Read，再把消息放进队列供
// 断言消费。
type wsClient struct {
	t    *testing.T
	conn *websocket.Conn
	ctx  context.Context
	in   chan api.ServerMessage
}

func dialWS(t *testing.T, base, token string) *wsClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
	t.Cleanup(cancel)
	url := "ws" + strings.TrimPrefix(base, "http") + "/api/v1/ws"
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	client := &wsClient{t: t, conn: conn, ctx: ctx, in: make(chan api.ServerMessage, 64)}
	go client.readLoop()
	client.send(map[string]any{"type": api.MsgAuth, "token": token})

	welcome := client.expect(api.MsgWelcome)
	if welcome.FrontendProtocol != api.FrontendProtocol {
		t.Fatalf("welcome carries frontend_protocol %d, want %d", welcome.FrontendProtocol, api.FrontendProtocol)
	}
	return client
}

// readLoop 是这条连接唯一的读取协程。
func (c *wsClient) readLoop() {
	defer close(c.in)
	for {
		_, data, err := c.conn.Read(c.ctx)
		if err != nil {
			return
		}
		var message api.ServerMessage
		if err := json.Unmarshal(data, &message); err != nil {
			continue
		}
		select {
		case c.in <- message:
		case <-c.ctx.Done():
			return
		}
	}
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

// expect 等待一条指定类型的消息，跳过其它类型（并把跳过的记录下来便于失败诊断）。
func (c *wsClient) expect(want string) api.ServerMessage {
	c.t.Helper()
	deadline := time.After(e2eTimeout)
	skipped := make([]string, 0, 4)
	for {
		select {
		case message, ok := <-c.in:
			if !ok {
				c.t.Fatalf("连接已关闭，未收到 %s（跳过了 %v）", want, skipped)
			}
			if message.Type == want {
				return message
			}
			skipped = append(skipped, message.Type)
		case <-deadline:
			c.t.Fatalf("等待 %s 超时（跳过了 %v）", want, skipped)
		}
	}
}

// drain 取走当前已排队的消息；不阻塞、不取消读取。
func (c *wsClient) drain() []api.ServerMessage {
	collected := make([]api.ServerMessage, 0, 8)
	for {
		select {
		case message, ok := <-c.in:
			if !ok {
				return collected
			}
			collected = append(collected, message)
		default:
			return collected
		}
	}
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

// readUntilRoleCard 跳过「已订阅但尚未开局」的那份 state，直到收到带角色卡的一份。
//
// 注意事项：连接建立时服务端会补发一份 waiting 阶段的 state（没有私有信息），
// 它和开局后的 state 类型相同，因此必须按内容而不是按类型判断。
func readUntilRoleCard(t *testing.T, client *wsClient) (api.ServerMessage, string) {
	t.Helper()
	for range 10 {
		message := client.expect(api.MsgState)
		if card := roleCardID(t, message); card != "" {
			return message, card
		}
	}
	t.Fatal("no state message carrying a role card arrived")
	return api.ServerMessage{}, ""
}

func rawMessages(messages []api.ServerMessage) string {
	encoded, err := json.Marshal(messages)
	if err != nil {
		return ""
	}
	return string(encoded)
}

// TestFullGameOverRealSockets 是主线验收：三个真人客户端走完整流程。
func TestFullGameOverRealSockets(t *testing.T) {
	cfg := config.Config{Addr: "127.0.0.1:0"}
	handler, hub, _ := build(cfg, zap.NewNop())
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = hub.Shutdown(shutdownCtx)
	}()
	server := httptest.NewServer(handler)
	defer server.Close()

	host := newTestClient(t, server.URL, "灵梦控")
	second := newTestClient(t, server.URL, "紫控")
	third := newTestClient(t, server.URL, "路人")

	var created roomPayload
	host.do(http.MethodPost, "/api/v1/rooms", host.token, map[string]any{
		"name":        "端到端测试局",
		"max_players": 3,
		"ruleset":     map[string]any{"mode": "basic"},
		"seed":        7,
	}, &created, http.StatusOK)
	roomID := created.Data.RoomID
	if created.Data.Phase != api.PhaseWaiting {
		t.Fatalf("new room phase = %q, want waiting", created.Data.Phase)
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
		clients[client.id] = dialWS(t, server.URL, client.token)
	}

	var started roomPayload
	host.do(http.MethodPost, "/api/v1/rooms/"+roomID+"/start", host.token, nil, &started, http.StatusOK)
	if started.Data.Phase != api.PhaseRunning || started.Data.GameID == nil {
		t.Fatalf("start did not switch the room to running: %+v", started.Data)
	}

	// 每人只应看到自己的角色卡。Core 可能在正式回合前要求一个或多个玩家选择起始场所，
	// 因此保存每名收件人的最新状态，并只提交 Core 枚举的合法动作来推进开局。
	dealt := map[string]string{}
	latest := map[string]api.ServerMessage{}
	for id, client := range clients {
		state, card := readUntilRoleCard(t, client)
		dealt[id] = card
		latest[id] = state
	}
	if len(dealt) != 3 {
		t.Fatalf("expected 3 role cards, got %+v", dealt)
	}
	seen := map[string]string{}
	for id, card := range dealt {
		if other, clash := seen[card]; clash {
			t.Fatalf("role %s dealt to both %s and %s", card, id, other)
		}
		seen[card] = id
	}
	for id, client := range clients {
		text := rawMessages(client.drain())
		for otherID, card := range dealt {
			if otherID == id {
				continue
			}
			if strings.Contains(text, `"`+card+`"`) {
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
	for guard := 0; guard < 16; guard++ {
		readyToMove := false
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
		clients[selectedBy].send(map[string]any{
			"type": api.MsgAction, "request_id": requestID, "action": selected,
		})
		response := clients[selectedBy].expect(api.MsgResponse)
		if response.RequestID != requestID || response.OK == nil || !*response.OK {
			t.Fatalf("opening action failed: %+v", response)
		}
		for id, client := range clients {
			latest[id] = client.expect(api.MsgState)
		}
	}
	if _, ok := dealt[turnOwner]; !ok {
		t.Fatalf("core named %q as the first player, but it is not in the roster", turnOwner)
	}

	// 当前行动者提交 Core 已枚举的掷骰移动：应收到 response（先）→ state（后）。
	actor := clients[turnOwner]
	actor.send(map[string]any{"type": api.MsgAction, "request_id": "c-1", "action": map[string]any{"type": "move", "mode": "dice"}})
	response := actor.expect(api.MsgResponse)
	if response.RequestID != "c-1" || response.OK == nil || !*response.OK {
		t.Fatalf("unexpected action response: %+v", response)
	}
	state := actor.expect(api.MsgState)
	if state.Seq == nil {
		t.Fatalf("state message carries no seq: %+v", state)
	}
	seq := *state.Seq

	// 断线补齐：新连接带 since_seq 同步，拿到增量事件。
	reconnected := clients[second.id]
	reconnected.send(map[string]any{"type": api.MsgSync, "since_seq": seq - 1})
	synced := reconnected.expect(api.MsgState)
	if synced.Seq == nil || *synced.Seq < seq {
		t.Fatalf("sync returned an older seq: %+v", synced.Seq)
	}

	// HTTP 侧的状态查询同样只返回请求者自己的私有信息。
	var view struct {
		OK   bool `json:"ok"`
		Data struct {
			Room    *api.Room       `json:"room"`
			Seq     int64           `json:"seq"`
			Private json.RawMessage `json:"private"`
		} `json:"data"`
	}
	host.do(http.MethodGet, "/api/v1/rooms/"+roomID+"/state", host.token, nil, &view, http.StatusOK)
	if view.Data.Seq < seq {
		t.Errorf("HTTP state returned seq %d, want >= %d", view.Data.Seq, seq)
	}
	text := string(view.Data.Private)
	for otherID, card := range dealt {
		if otherID == host.id {
			continue
		}
		if strings.Contains(text, card) {
			t.Errorf("HTTP state for %s leaked %s's role card", host.id, otherID)
		}
	}
}

// TestWebSocketRejectsUnauthenticated 断言 bad first message 会以 4001 关闭连接。
func TestWebSocketRejectsUnauthenticated(t *testing.T) {
	cfg := config.Config{Addr: "127.0.0.1:0"}
	handler, hub, _ := build(cfg, zap.NewNop())
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = hub.Shutdown(shutdownCtx)
	}()
	server := httptest.NewServer(handler)
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), e2eTimeout)
	defer cancel()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/api/v1/ws"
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
