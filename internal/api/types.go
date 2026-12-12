// Package api 定义 Server 对前端的线上协议（docs/server.md）。
//
// 注意事项：本包只描述「前端可见」的字段。Core 真值、他人视图、命莲寺弃牌堆内容
// 一律不进入这些 DTO（docs/server.md）。
package api

import (
	"encoding/json"
	"time"
)

// FrontendProtocol 是本包所定义协议的版本号（docs/server.md）。
//
// 注意事项：破坏性变更时 +1，并在 docs/server.md 中记录兼容性变化。
const FrontendProtocol = 1

// CoreProtocol 是 Core 的 protocol 字段取值（../touranki-core/docs/engine.md）。
const CoreProtocol = 1

// 房间阶段（docs/server.md）。
const (
	PhaseWaiting  = "waiting"
	PhaseRunning  = "running"
	PhaseFinished = "finished"
)

// Server 自有错误码（docs/server.md）。
const (
	CodeBadMessage              = "BAD_MESSAGE"
	CodeUnauthorized            = "UNAUTHORIZED"
	CodeForbidden               = "FORBIDDEN"
	CodeRoomNotFound            = "ROOM_NOT_FOUND"
	CodeRoomFull                = "ROOM_FULL"
	CodeRoomStarted             = "ROOM_STARTED"
	CodeRoomNotReady            = "ROOM_NOT_READY"
	CodeAlreadyInRoom           = "ALREADY_IN_ROOM"
	CodeNotInRoom               = "NOT_IN_ROOM"
	CodeNotHost                 = "NOT_HOST"
	CodeProtocolVersionMismatch = "PROTOCOL_VERSION_MISMATCH"
	CodeRateLimited             = "RATE_LIMITED"
	CodeInternal                = "INTERNAL"
)

// Error 是失败响应体（docs/server.md）。
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// NewError 构造一条错误。
//
// 参数：
//   - code string：上述错误码之一。
//   - message string：面向开发者的原因，不包含 token 等敏感内容。
func NewError(code, message string) *Error {
	return &Error{Code: code, Message: message}
}

// Error 实现 error 接口。
func (e *Error) Error() string { return e.Code + ": " + e.Message }

// HTTPStatus 返回该错误码对应的 HTTP 状态码（docs/server.md）。
func (e *Error) HTTPStatus() int {
	switch e.Code {
	case CodeUnauthorized:
		return 401
	case CodeForbidden, CodeNotHost:
		return 403
	case CodeRoomNotFound:
		return 404
	case CodeRoomFull, CodeRoomStarted, CodeAlreadyInRoom, CodeNotInRoom, CodeRoomNotReady:
		return 409
	case CodeProtocolVersionMismatch:
		return 426
	case CodeRateLimited:
		return 429
	case CodeInternal:
		return 500
	default:
		return 400
	}
}

// Envelope 是 HTTP 响应信封（docs/server.md）：成功 {ok:true,data}，失败 {ok:false,error}。
type Envelope struct {
	OK    bool   `json:"ok"`
	Data  any    `json:"data,omitempty"`
	Error *Error `json:"error,omitempty"`
}

// RoomPlayer 是房间内的成员快照（docs/server.md）。
type RoomPlayer struct {
	PlayerID string `json:"player_id"`
	Name     string `json:"name"`
	Seat     int    `json:"seat"`
	Online   bool   `json:"online"`
	Bot      bool   `json:"bot,omitempty"`
	// Ready 是「准备就绪」标记：准备阶段（waiting）里由玩家自己设置，房主开局要求全员就绪。
	Ready bool `json:"ready"`
}

// RoomResult 是 Server 侧的对局结论。
//
// 注意事项：只有在 Server 主动结束房间时才有值（玩家认输 / 连续超时判负）；
// 规则意义上的胜负仍以 Core 给出的 state.result 为准。
type RoomResult struct {
	Reason   string    `json:"reason"`             // 目前仅 "conceded"（认输）
	Cause    string    `json:"cause,omitempty"`    // timeout（连续超时）/ disconnect（掉线超时）
	Conceder string    `json:"conceder,omitempty"` // 认输的玩家 id
	At       time.Time `json:"at"`                 // 结论产生时刻
}

// Room 是房间快照（docs/server.md）。
//
// 注意事项：Ruleset 原样透传 Core 的 ruleset 对象（docs/server.md：Server 不做字段级以外的加工）。
type Room struct {
	RoomID       string          `json:"room_id"`
	Name         string          `json:"name"`
	Phase        string          `json:"phase"`
	HostPlayerID string          `json:"host_player_id"`
	MaxPlayers   int             `json:"max_players"`
	IsPublic     bool            `json:"is_public"`
	Players      []RoomPlayer    `json:"players"`
	Ruleset      json.RawMessage `json:"ruleset"`
	GameID       *string         `json:"game_id"`
	CreatedAt    time.Time       `json:"created_at"`
	ExpiresAt    time.Time       `json:"expires_at"`
	Seeded       bool            `json:"seeded"`
	StartedAt    *time.Time      `json:"started_at"`
	FinishedAt   *time.Time      `json:"finished_at"`
	// TurnPlayer 是当前需要行动的人（有 pending 时是待回应的玩家，否则是当前回合玩家）。
	TurnPlayer string `json:"turn_player,omitempty"`
	// TurnDeadline 是该行动者的回合时限（RFC3339）；行动者掉线或对局未进行时省略。
	TurnDeadline *time.Time `json:"turn_deadline,omitempty"`
	// Result 见 RoomResult。
	Result *RoomResult `json:"result,omitempty"`
}

// Session 是创建会话的响应体（docs/server.md）。
type Session struct {
	PlayerID  string     `json:"player_id"`
	Token     string     `json:"token"`
	Name      string     `json:"name"`
	ExpiresAt *time.Time `json:"expires_at"`
}

// Version 是 GET /api/v1/version 的响应体（docs/server.md）。
type Version struct {
	Server           string `json:"server"`
	FrontendProtocol int    `json:"frontend_protocol"`
	CoreProtocol     int    `json:"core_protocol"`
}

// CreateRoomRequest 是 POST /api/v1/rooms 的请求体（docs/server.md）。
type CreateRoomRequest struct {
	Name       string          `json:"name"`
	MaxPlayers *int            `json:"max_players"`
	IsPublic   *bool           `json:"is_public"`
	Ruleset    json.RawMessage `json:"ruleset"`
	Seed       *int64          `json:"seed"`
}

// RoomState 是 GET /api/v1/rooms/{id}/state 的响应体（docs/server.md）。
//
// 注意事项：Events 仅在请求带 since_seq 时出现（docs/server.md：不传时只返回全量状态）。
type RoomState struct {
	Room    *Room           `json:"room"`
	Seq     int64           `json:"seq"`
	State   json.RawMessage `json:"state"`
	Private json.RawMessage `json:"private"`
	Pending json.RawMessage `json:"pending"`
	Events  json.RawMessage `json:"events,omitempty"`
	// LegalActions 是该收件人此刻可以提交的全部 action（Core 按收件人枚举，前端原样回发）；
	// 空数组表示此刻只能等待（docs/server.md）。
	LegalActions json.RawMessage `json:"legal_actions,omitempty"`
	// WaitingFor 是当前 pending 询问的归属玩家；没有询问时为空（省略）。
	WaitingFor string `json:"waiting_for,omitempty"`
}

// ClientMessage 是客户端 → 服务端的 WebSocket 消息（docs/server.md）。
type ClientMessage struct {
	Type      string          `json:"type"`
	Token     string          `json:"token,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
	RoomID    string          `json:"room_id,omitempty"`
	Text      string          `json:"text,omitempty"`
	Action    json.RawMessage `json:"action,omitempty"`
	SinceSeq  *int64          `json:"since_seq,omitempty"`
	TS        json.RawMessage `json:"ts,omitempty"`
}

// ChatMessage 是房间公屏的一条纯文本消息，序号独立于对局 seq。
type ChatMessage struct {
	ID       int64     `json:"id"`
	PlayerID string    `json:"player_id"`
	Name     string    `json:"name"`
	Text     string    `json:"text"`
	SentAt   time.Time `json:"sent_at"`
}

// ChatBatch 是实时公屏推送和主动补齐共用的载荷。
type ChatBatch struct {
	RoomID   string        `json:"room_id"`
	Messages []ChatMessage `json:"messages"`
}

// ServerMessage 是服务端 → 客户端的 WebSocket 消息（docs/server.md）。
//
// 注意事项：结构上不包含 token 字段，避免任何回显凭据的路径。
type ServerMessage struct {
	Type string `json:"type"`

	// welcome
	PlayerID         string     `json:"player_id,omitempty"`
	Name             string     `json:"name,omitempty"`
	FrontendProtocol int        `json:"frontend_protocol,omitempty"`
	ServerTime       *time.Time `json:"server_time,omitempty"`

	// room / state
	Room    *Room           `json:"room,omitempty"`
	Seq     *int64          `json:"seq,omitempty"`
	State   json.RawMessage `json:"state,omitempty"`
	Private json.RawMessage `json:"private"`
	Pending json.RawMessage `json:"pending"`
	// LegalActions 是该收件人此刻可以提交的全部 action（Core 按收件人枚举，前端原样回发）；
	// 空数组表示此刻只能等待（docs/server.md）。
	LegalActions json.RawMessage `json:"legal_actions,omitempty"`
	// WaitingFor 是当前 pending 询问的归属玩家；没有询问时为空（省略）。
	WaitingFor string `json:"waiting_for,omitempty"`

	// events
	Events json.RawMessage `json:"events,omitempty"`

	// chat
	*ChatBatch

	// response / error
	RequestID string `json:"request_id,omitempty"`
	OK        *bool  `json:"ok,omitempty"`
	Error     *Error `json:"error,omitempty"`

	// pong
	TS json.RawMessage `json:"ts,omitempty"`
}

// 服务端 → 客户端的消息类型（docs/server.md）。
const (
	MsgWelcome  = "welcome"
	MsgRoom     = "room"
	MsgState    = "state"
	MsgEvents   = "events"
	MsgChat     = "chat" // 双向：客户端发言，服务端推送消息或补齐历史。
	MsgResponse = "response"
	MsgPong     = "pong"
	MsgError    = "error"
)

// 客户端 → 服务端的消息类型（docs/server.md）。
const (
	MsgAuth     = "auth"
	MsgAction   = "action"
	MsgSync     = "sync"
	MsgChatSync = "chat_sync"
	MsgPing     = "ping"
)

// WebSocket 关闭码（docs/server.md）。
const (
	CloseUnauthorized  = 4001
	CloseBadMessage    = 4002
	CloseHeartbeatMiss = 4008
	CloseRoomExpired   = 4009
)
