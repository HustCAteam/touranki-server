// Package session 管理游客会话（docs/server.md）。
//
// 注意事项：token 即身份。它不得出现在 URL、日志正文或任何响应体中（创建会话的
// 响应除外）。
package session

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// NameMaxRunes 是玩家名的长度上限（以字符计）。
const NameMaxRunes = 24

// ErrInvalidName 表示玩家名不合法。
var ErrInvalidName = errors.New("session: name must be 1..24 characters after trimming")

// Session 是一次游客会话。
//
// 注意事项：v1 的游客 token 长期有效（docs/server.md），因此没有过期字段；协议里的
// expires_at 恒为 null。
type Session struct {
	// PlayerID 是玩家 id，形如 "p-3f9c1a2b4d5e"。
	PlayerID string
	// Token 是访问凭据，形如 "tk_..."。
	Token string
	// Name 是玩家名。
	Name string
}

// Store 保存会话与在线状态。
//
// 注意事项：在线状态随 WS 连接建立 / 断开更新，房间快照据此渲染 players[].online。
type Store struct {
	mu       sync.RWMutex
	byToken  map[string]Session
	byPlayer map[string]Session
	presence map[string]Presence
	now      func() time.Time

	// 凭据生成器可注入，便于测试冲突处理。
	newID    func() string
	newToken func() string
}

// NewStore 构造空会话表。
func NewStore() *Store {
	return NewStoreWithClock(time.Now)
}

// NewStoreWithClock 让连接登记与房间调度使用同一时钟。
func NewStoreWithClock(now func() time.Time) *Store {
	return &Store{
		byToken:  make(map[string]Session),
		byPlayer: make(map[string]Session),
		presence: make(map[string]Presence),
		now:      now,
		newID:    randomPlayerID,
		newToken: func() string { return "tk_" + randomHex(16) },
	}
}

// Create 创建一条游客会话。
//
// 参数：
//   - name string：玩家名，去掉首尾空白后必须为 1..NameMaxRunes 个字符。
//
// 返回值：
//   - Session：新建的会话。
//   - error：名称为空或过长时为 ErrInvalidName。
func (s *Store) Create(name string) (Session, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > NameMaxRunes {
		return Session{}, ErrInvalidName
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	created := Session{
		PlayerID: unusedCredential(s.newID, s.byPlayer),
		Token:    unusedCredential(s.newToken, s.byToken),
		Name:     trimmed,
	}
	s.byToken[created.Token] = created
	s.byPlayer[created.PlayerID] = created
	return created, nil
}

// unusedCredential 在持有 Store 写锁时只重抽冲突的凭据。
func unusedCredential(generate func() string, index map[string]Session) string {
	for {
		value := generate()
		if _, exists := index[value]; !exists {
			return value
		}
	}
}

// Get 按 token 查找会话。
//
// 返回值：
//   - Session：命中的会话。
//   - bool：token 无效时为 false。
func (s *Store) Get(token string) (Session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	found, ok := s.byToken[token]
	return found, ok
}

// Lookup 按 player id 查找会话（房间快照需要玩家名）。
//
// 返回值：
//   - Session：命中的会话。
//   - bool：玩家 id 不存在时为 false。
func (s *Store) Lookup(playerID string) (Session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	found, ok := s.byPlayer[playerID]
	return found, ok
}

// Presence 同时保留最近一次上下线的登记时刻；房间可能在重连后才收到断线通知。
type Presence struct {
	Online                      bool
	ConnectedAt, DisconnectedAt time.Time
}

// SetOnline 只记录实际变化，新连接顶替在线连接不重置上线时间。
func (s *Store) SetOnline(playerID string, online bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.presence[playerID]
	if p.Online == online {
		return
	}
	p.Online = online
	if online {
		p.ConnectedAt = s.now()
	} else {
		p.DisconnectedAt = s.now()
	}
	s.presence[playerID] = p
}

// Presence 在同一把锁下读取连接状态及其变更时间。
func (s *Store) Presence(playerID string) Presence {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.presence[playerID]
}

// IsOnline 返回某玩家当前是否有实时连接。
func (s *Store) IsOnline(playerID string) bool {
	return s.Presence(playerID).Online
}

func randomPlayerID() string { return "p-" + randomHex(6) }

func randomHex(size int) string {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		panic("session: crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(buf)
}
