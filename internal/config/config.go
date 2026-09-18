// Package config 读取 Server 的运行配置（README §11）。
package config

import (
	"fmt"
	"os"
	"strings"

	"go.uber.org/zap/zapcore"
)

// 环境变量名（README §11）。
const (
	EnvAddr           = "TOURANKI_ADDR"
	EnvLogLevel       = "TOURANKI_LOG_LEVEL"
	EnvLogFormat      = "TOURANKI_LOG_FORMAT"
	EnvAllowedOrigins = "TOURANKI_ALLOWED_ORIGINS"
)

// Config 是 Server 的运行配置。
type Config struct {
	// Addr 是监听地址，默认 ":8080"。
	Addr string
	// LogLevel 是 zap 的最低日志级别，默认 info。
	LogLevel zapcore.Level
	// LogFormat 是 "json" 或 "console"，默认 json。
	LogFormat string
	// AllowedOrigins 是允许的前端来源白名单；为空表示只允许同源（README §11）。
	//
	// 注意事项：它同时约束 HTTP 的 CORS 与 WebSocket 握手的 Origin 校验。
	AllowedOrigins []string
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
// 同源（Origin 与 Host 一致）始终放行；白名单为空时只允许同源（README §11）。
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
