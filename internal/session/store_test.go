package session

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCreateValidatesName(t *testing.T) {
	store := NewStore()
	for _, name := range []string{"", "   ", strings.Repeat("长", NameMaxRunes+1)} {
		if _, err := store.Create(name); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Create(%q) = %v, want ErrInvalidName", name, err)
		}
	}
	created, err := store.Create("  灵梦控  ")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Name != "灵梦控" {
		t.Errorf("name was not trimmed: %q", created.Name)
	}
	if utf8.RuneCountInString(created.Name) != 3 {
		t.Errorf("name should count runes, got %d", utf8.RuneCountInString(created.Name))
	}
	if !strings.HasPrefix(created.PlayerID, "p-") || !strings.HasPrefix(created.Token, "tk_") {
		t.Errorf("id/token prefixes are part of the protocol: %+v", created)
	}
}

func TestCreateIssuesUniqueCredentials(t *testing.T) {
	store := NewStore()
	seenTokens := map[string]bool{}
	seenPlayers := map[string]bool{}
	for attempt := range 200 {
		created, err := store.Create("玩家")
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if seenTokens[created.Token] || seenPlayers[created.PlayerID] {
			t.Fatalf("duplicate credential issued at attempt %d: %+v", attempt, created)
		}
		seenTokens[created.Token] = true
		seenPlayers[created.PlayerID] = true
		if len(created.Token) != len("tk_")+32 {
			t.Fatalf("token should carry 128 bits of entropy, got %q", created.Token)
		}
	}
}

func TestGetAndLookupResolveTheSameSession(t *testing.T) {
	store := NewStore()
	created, err := store.Create("紫控")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	byToken, ok := store.Get(created.Token)
	if !ok || byToken.PlayerID != created.PlayerID {
		t.Fatalf("Get(%q) = %+v, %v", created.Token, byToken, ok)
	}
	byPlayer, ok := store.Lookup(created.PlayerID)
	if !ok || byPlayer.Token != created.Token {
		t.Fatalf("Lookup(%q) = %+v, %v", created.PlayerID, byPlayer, ok)
	}
	if _, ok := store.Get("tk_unknown"); ok {
		t.Error("unknown token must not resolve")
	}
	if _, ok := store.Lookup("p-unknown"); ok {
		t.Error("unknown player must not resolve")
	}
}

func TestOnlineStateTracksConnections(t *testing.T) {
	store := NewStore()
	created, err := store.Create("路人")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if store.IsOnline(created.PlayerID) {
		t.Error("a fresh session must be offline")
	}
	store.SetOnline(created.PlayerID, true)
	if !store.IsOnline(created.PlayerID) {
		t.Error("player should be online after SetOnline(true)")
	}
	store.SetOnline(created.PlayerID, false)
	if store.IsOnline(created.PlayerID) {
		t.Error("player should be offline after SetOnline(false)")
	}
}
