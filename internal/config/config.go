// Package config 读取 Server 的运行配置（docs/server.md）。
package config

import (
	"fmt"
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
			if trimmed := strings.TrimRight(strings.TrimSpace(origin), "/"); trimmed != "" {
				cfg.AllowedOrigins = append(cfg.AllowedOrigins, trimmed)
			}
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

// OriginAllowed 判断请求来源是否允许。
//
// 参数：
//   - origin string：请求的 Origin 头。
//   - host string：请求的 Host 头，用于同源判断。
//
// 返回值：
//   - bool：允许时为 true。
//
// 注意事项：Origin 为空表示非浏览器客户端（curl、测试）以外的场景，一律放行；
// 同源（Origin 与 Host 一致）始终放行；白名单为空时只允许同源（docs/server.md）。
func (c Config) OriginAllowed(origin, host string) bool {
	if origin == "" {
		return true
	}
	trimmed := strings.TrimRight(origin, "/")
	if host != "" && (trimmed == "http://"+host || trimmed == "https://"+host) {
		return true
	}
	for _, allowed := range c.AllowedOrigins {
		if allowed == trimmed {
			return true
		}
	}
	return false
}
