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

func TestCreateRetriesOnlyCollidingCredential(t *testing.T) {
	store := NewStore()
	sequence := func(values ...string) func() string {
		return func() string {
			t.Helper()
			if len(values) == 0 {
				t.Fatal("unexpected credential retry")
			}
			next := values[0]
			values = values[1:]
			return next
		}
	}
	store.newID = sequence("p-1", "p-1", "p-2", "p-3")
	store.newToken = sequence("tk_1", "tk_2", "tk_1", "tk_2", "tk_3")
	want := []Session{
		{PlayerID: "p-1", Token: "tk_1", Name: "灵梦"},
		{PlayerID: "p-2", Token: "tk_2", Name: "魔理沙"},
		{PlayerID: "p-3", Token: "tk_3", Name: "早苗"},
	}
	for _, sess := range want {
		if got, err := store.Create(sess.Name); err != nil || got != sess {
			t.Fatalf("Create(%q) = %+v, %v; want %+v", sess.Name, got, err, sess)
		}
	}
	for _, sess := range want {
		if got, ok := store.Get(sess.Token); !ok || got != sess {
			t.Errorf("Get(%q) = %+v, %v; want %+v", sess.Token, got, ok, sess)
		}
		if got, ok := store.Lookup(sess.PlayerID); !ok || got != sess {
			t.Errorf("Lookup(%q) = %+v, %v; want %+v", sess.PlayerID, got, ok, sess)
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
