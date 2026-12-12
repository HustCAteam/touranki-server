// Package config 读取 Server 的运行配置（docs/server.md）。
package config

import (
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap/zapcore"
)

// 环境变量名（docs/server.md）。
const (
	EnvAddr            = "TOURANKI_ADDR"
	EnvLogLevel        = "TOURANKI_LOG_LEVEL"
	EnvLogFormat       = "TOURANKI_LOG_FORMAT"
	EnvAllowedOrigins  = "TOURANKI_ALLOWED_ORIGINS"
	EnvTurnTimeout     = "TOURANKI_TURN_TIMEOUT"
	EnvTimeoutStrikes  = "TOURANKI_TIMEOUT_STRIKES"
	EnvDisconnectGrace = "TOURANKI_DISCONNECT_GRACE"
)

// Config 是 Server 的运行配置。
type Config struct {
	// Addr 是监听地址，默认 ":8080"。
	Addr string
	// LogLevel 是 zap 的最低日志级别，默认 info。
	LogLevel zapcore.Level
	// LogFormat 是 "json" 或 "console"，默认 json。
	LogFormat string
	// AllowedOrigins 是允许的前端来源白名单；为空表示只允许同源（docs/server.md）。
	//
	// 注意事项：它同时约束 HTTP 的 CORS 与 WebSocket 握手的 Origin 校验。
	AllowedOrigins []string
	// TurnTimeout 是单个回合的时限，默认 60s；设为 0 关闭回合计时。
	TurnTimeout time.Duration
	// TimeoutStrikes 是判认输所需的连续超时次数，默认 3。
	TimeoutStrikes int
	// DisconnectGrace 是行动者掉线后的宽限时间，默认 120s。
	DisconnectGrace time.Duration
}

// Load 从环境变量读取配置；任何取值不合法都返回错误而不是静默取默认值。
//
// 返回值：
//   - Config：解析后的配置。
//   - error：环境变量取值不合法时非空。
func Load() (Config, error) {
	cfg := Config{
		Addr:      value(EnvAddr, ":8080"),
		LogFormat: value(EnvLogFormat, "json"),
	}
	var err error
	if cfg.TurnTimeout, err = duration(EnvTurnTimeout, 60*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.DisconnectGrace, err = duration(EnvDisconnectGrace, 120*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.TimeoutStrikes, err = integer(EnvTimeoutStrikes, 3, 1, 100); err != nil {
		return Config{}, err
	}
	level := value(EnvLogLevel, "info")
	if err := cfg.LogLevel.UnmarshalText([]byte(level)); err != nil {
		return Config{}, fmt.Errorf("%s: %q is not a zap level: %w", EnvLogLevel, level, err)
	}
	switch cfg.LogFormat {
	case "json", "console":
	default:
		return Config{}, fmt.Errorf("%s: %q must be json or console", EnvLogFormat, cfg.LogFormat)
	}
	if raw := strings.TrimSpace(os.Getenv(EnvAllowedOrigins)); raw != "" {
		for _, origin := range strings.Split(raw, ",") {
			trimmed := strings.TrimSpace(origin)
			if trimmed == "" {
				continue
			}
			trimmed = strings.TrimSuffix(trimmed, "/")
			if _, ok := parseOrigin(trimmed); !ok {
				return Config{}, fmt.Errorf("%s: %q is not an HTTP origin", EnvAllowedOrigins, origin)
			}
			cfg.AllowedOrigins = append(cfg.AllowedOrigins, trimmed)
		}
	}
	return cfg, nil
}

// duration 读取时长型环境变量；空值取默认值，非法值返回错误。
func duration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %q is not a duration: %w", key, raw, err)
	}
	if parsed < 0 {
		return 0, fmt.Errorf("%s: %q must not be negative", key, raw)
	}
	return parsed, nil
}

// integer 读取整数型环境变量并校验范围。
func integer(key string, fallback, min, max int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %q is not an integer: %w", key, raw, err)
	}
	if parsed < min || parsed > max {
		return 0, fmt.Errorf("%s: %d out of range [%d, %d]", key, parsed, min, max)
	}
	return parsed, nil
}

func value(key, fallback string) string {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		return raw
	}
	return fallback
}

// CheckOrigin 统一判断 REST 与 WebSocket 来源。只信任实际连接的 TLS 状态和
// 请求的 Host；在反代终止 TLS 时，须显式把浏览器使用的来源加入白名单。
func (c Config) CheckOrigin(r *http.Request) (origin string, cross, allowed bool) {
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return "", false, true
	}
	if len(values) != 1 {
		return "", true, false
	}
	origin = strings.TrimSuffix(values[0], "/")
	source, ok := parseOrigin(origin)
	if !ok {
		return origin, true, false
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if target, ok := originFor(scheme, r.Host); ok && source == target {
		return origin, false, true
	}
	for _, entry := range c.AllowedOrigins {
		if entry == origin {
			return origin, true, true
		}
		if candidate, ok := parseOrigin(entry); ok && source == candidate {
			return origin, true, true
		}
	}
	return origin, true, false
}

type webOrigin struct {
	scheme, host string
	port         uint16
}

func parseOrigin(raw string) (webOrigin, bool) {
	scheme, authority, ok := strings.Cut(raw, "://")
	if !ok {
		return webOrigin{}, false
	}
	return originFor(strings.ToLower(scheme), authority)
}

// originFor 只接受主机和可选的数字端口，不接受用户信息、路径或转义形式。
// IPv6 必须带方括号，且不能含只在本机有意义的接口区标识。
func originFor(scheme, authority string) (webOrigin, bool) {
	key := webOrigin{scheme: scheme}
	switch scheme {
	case "http":
		key.port = 80
	case "https":
		key.port = 443
	default:
		return webOrigin{}, false
	}
	host := authority
	if i := strings.LastIndexByte(authority, ':'); i >= 0 && !strings.HasSuffix(authority, "]") {
		n, err := strconv.ParseUint(authority[i+1:], 10, 16)
		if err != nil {
			return webOrigin{}, false
		}
		key.port = uint16(n)
		host = authority[:i]
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		ip, err := netip.ParseAddr(host[1 : len(host)-1])
		if err != nil || !ip.Is6() || ip.Zone() != "" {
			return webOrigin{}, false
		}
		key.host = ip.String()
		return key, true
	}
	if host == "" {
		return webOrigin{}, false
	}
	for _, c := range host {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_') {
			return webOrigin{}, false
		}
	}
	key.host = strings.ToLower(host)
	return key, true
}
