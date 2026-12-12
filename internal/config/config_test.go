package config

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Addr != ":8080" || cfg.LogFormat != "json" || cfg.LogLevel.String() != "info" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if len(cfg.AllowedOrigins) != 0 {
		t.Fatalf("default allowlist should be empty (same-origin only), got %v", cfg.AllowedOrigins)
	}
}

func TestLoadReadsAndValidatesEnvironment(t *testing.T) {
	t.Setenv(EnvAddr, "127.0.0.1:9000")
	t.Setenv(EnvLogLevel, "debug")
	t.Setenv(EnvLogFormat, "console")
	t.Setenv(EnvAllowedOrigins, " http://localhost:5173 , https://play.example/ ,, ")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Addr != "127.0.0.1:9000" || cfg.LogFormat != "console" || cfg.LogLevel.String() != "debug" {
		t.Fatalf("environment was not applied: %+v", cfg)
	}
	want := []string{"http://localhost:5173", "https://play.example"}
	if len(cfg.AllowedOrigins) != len(want) {
		t.Fatalf("allowed origins = %v, want %v (空白项与结尾斜杠应被规范化)", cfg.AllowedOrigins, want)
	}
	for index, origin := range want {
		if cfg.AllowedOrigins[index] != origin {
			t.Errorf("allowed origins[%d] = %q, want %q", index, cfg.AllowedOrigins[index], origin)
		}
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	t.Setenv(EnvLogLevel, "verbose")
	if _, err := Load(); err == nil {
		t.Error("invalid log level must be rejected instead of silently defaulting")
	}
	t.Setenv(EnvLogLevel, "info")
	t.Setenv(EnvLogFormat, "xml")
	if _, err := Load(); err == nil {
		t.Error("invalid log format must be rejected")
	}
}

func TestLoadRejectsInvalidOrigins(t *testing.T) {
	for _, value := range []string{"*", "https://user@host", "https://host/app", "http://localhost:99999", "http://app,ws://second"} {
		t.Setenv(EnvAllowedOrigins, value)
		if _, err := Load(); err == nil {
			t.Errorf("Load accepted %s=%q", EnvAllowedOrigins, value)
		}
	}
}

func TestCheckOrigin(t *testing.T) {
	cfg := Config{AllowedOrigins: []string{"https://play.example", "http://localhost:5173"}}
	cases := []struct {
		name, target, origin string
		cross, allowed       bool
	}{
		{"非浏览器", "http://example.com", "", false, true},
		{"明文", "http://example.com", "http://example.com", false, true},
		{"TLS", "https://example.com", "https://example.com", false, true},
		{"TLS 默认端口", "https://example.com:443", "https://EXAMPLE.com", false, true},
		{"明文默认端口", "http://example.com", "http://example.com:80", false, true},
		{"非默认端口", "http://127.0.0.1:5173", "http://127.0.0.1:5173", false, true},
		{"IPv6", "https://[::1]", "https://[0:0:0:0:0:0:0:1]:443", false, true},
		{"端口不同", "http://example.com", "http://example.com:5173", true, false},
		{"明文伪造 TLS", "http://example.com", "https://example.com", true, false},
		{"TLS 来自明文", "https://example.com", "http://example.com", true, false},
		{"白名单反代", "http://play.example", "https://play.example", true, true},
		{"白名单默认端口", "http://server.example", "https://play.example:443", true, true},
		{"白名单不同端口", "http://server.example", "http://localhost:5174", true, false},
		{"白名单结尾斜杠", "http://server.example", "https://play.example/", true, true},
		{"不同协议", "http://server.example", "http://play.example", true, false},
		{"前缀欺骗", "http://example.com", "http://example.com.evil.example", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, tc.target, nil)
			r.Header.Set("X-Forwarded-Proto", "https")
			r.Header.Set("X-Forwarded-Host", "play.example")
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			origin, cross, allowed := cfg.CheckOrigin(r)
			if cross != tc.cross || allowed != tc.allowed || (allowed && origin != tc.origin && origin+"/" != tc.origin) {
				t.Errorf("CheckOrigin = (%q, %v, %v), want (%q, %v, %v)", origin, cross, allowed, tc.origin, tc.cross, tc.allowed)
			}
		})
	}
}

func TestCheckOriginRejectsMalformedAndMultipleHeaders(t *testing.T) {
	for _, value := range []string{
		"", "null", "https://", "https://app:", "https://app:65536",
		"https://app?", "https://app#", "https://app//", "https://app/path",
		"https://user@app", "https://app@evil", "https://%61pp", "https://app,https://evil",
		"https://app https://evil", "https://app\\@evil", "https://[::1%25lo]",
	} {
		r := httptest.NewRequest(http.MethodGet, "https://app", nil)
		r.Header.Set("Origin", value)
		if _, _, ok := (Config{}).CheckOrigin(r); ok {
			t.Errorf("accepted Origin %q", value)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "https://app", nil)
	r.Header.Add("Origin", "https://app")
	r.Header.Add("Origin", "https://other")
	if _, _, ok := (Config{}).CheckOrigin(r); ok {
		t.Error("accepted multiple origins")
	}
}
