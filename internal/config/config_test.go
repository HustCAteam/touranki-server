package config

import "testing"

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

func TestOriginAllowed(t *testing.T) {
	cfg := Config{AllowedOrigins: []string{"https://play.example"}}
	cases := []struct {
		name   string
		origin string
		host   string
		want   bool
	}{
		{"非浏览器客户端没有 Origin", "", "example.com", true},
		{"同源 http", "http://example.com", "example.com", true},
		{"同源 https", "https://example.com", "example.com", true},
		{"同源带端口", "http://127.0.0.1:5173", "127.0.0.1:5173", true},
		{"白名单命中", "https://play.example", "server.example", true},
		{"白名单带结尾斜杠", "https://play.example/", "server.example", true},
		{"跨站未授权", "https://evil.example", "server.example", false},
		{"伪造同名主机但协议不符", "http://play.example", "server.example", false},
		{"同源判断不吃前缀欺骗", "http://example.com.evil.example", "example.com", false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := cfg.OriginAllowed(testCase.origin, testCase.host); got != testCase.want {
				t.Errorf("OriginAllowed(%q, %q) = %v, want %v", testCase.origin, testCase.host, got, testCase.want)
			}
		})
	}
}

func TestOriginAllowedWithoutAllowlistIsSameOriginOnly(t *testing.T) {
	cfg := Config{}
	if !cfg.OriginAllowed("http://example.com", "example.com") {
		t.Error("same-origin must always be allowed")
	}
	if cfg.OriginAllowed("https://evil.example", "example.com") {
		t.Error("empty allowlist must not allow cross-origin")
	}
}
