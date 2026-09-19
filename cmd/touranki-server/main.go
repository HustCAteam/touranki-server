// Command touranki-server 组装并运行权威服务（README §1、§2、§11）。
//
// 注意事项：本文件只做装配 —— 配置、日志、Core、房间管理器、WebSocket hub 与
// HTTP 路由。任何游戏规则都不属于这里。
package main

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	tourankicore "touranki-core"

	"touranki-server/internal/config"
	"touranki-server/internal/httpapi"
	"touranki-server/internal/room"
	"touranki-server/internal/session"
	"touranki-server/internal/ws"
)

// 退出码：2 表示启动参数 / 配置有问题（与 Core CLI 的约定一致）。
const exitUsage = 2

// webFS 是内嵌的前端调试客户端（web/ 目录）：GET / 就能打开，和 REST 同源，
// 因此不需要额外的 CORS 或 Origin 白名单配置。
//
//go:embed web
var webFS embed.FS

// shutdownTimeout 是收到信号后等待 HTTP 与 WebSocket 连接排空的上限。
const shutdownTimeout = 10 * time.Second

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitUsage)
	}
	logger, err := newLogger(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitUsage)
	}
	defer func() { _ = logger.Sync() }()

	handler, hub, rooms := build(cfg, logger)
	// 回合计时：1 秒推进一次；超时由房间层代打合法动作（OPEN-10）。
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	go func() {
		for range ticker.C {
			rooms.Tick(time.Now())
		}
	}()
	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // WebSocket 与长轮询需要不设上限；单条 HTTP 由 handler 自行控制。
		IdleTimeout:       120 * time.Second,
	}

	context_, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serving := make(chan error, 1)
	go func() {
		logger.Info("server listening", zap.String("addr", cfg.Addr), zap.Strings("allowed_origins", cfg.AllowedOrigins))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serving <- err
			return
		}
		serving <- nil
	}()

	select {
	case err := <-serving:
		if err != nil {
			logger.Error("server failed", zap.Error(err))
			os.Exit(1)
		}
	case <-context_.Done():
		logger.Info("shutdown requested")
		shutdownContext, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		// WebSocket 连接是被 hijack 的，http.Server.Shutdown 不会关闭它们，必须显式排空。
		if err := hub.Shutdown(shutdownContext); err != nil {
			logger.Warn("websocket drain did not finish cleanly", zap.Error(err))
		}
		if err := server.Shutdown(shutdownContext); err != nil {
			logger.Warn("http shutdown did not finish cleanly", zap.Error(err))
		}
		_ = rooms // 房间只在内存中，没有落盘收尾（README OPEN-5）。
	}
}

// build 按依赖顺序装配各层：会话 → 房间 → WebSocket hub → HTTP 路由。
//
// 参数：
//   - cfg config.Config：运行配置。
//   - logger *zap.Logger：根日志器。
//
// 返回值：
//   - http.Handler：包含 REST 与 /api/v1/ws 的完整路由。
//   - *ws.Hub：实时通道，停机时需要显式排空。
//   - *room.Manager：房间管理器，供测试与观测使用。
func build(cfg config.Config, logger *zap.Logger) (http.Handler, *ws.Hub, *room.Manager) {
	sessions := session.NewStore()
	engine := tourankicore.New(tourankicore.Options{Logger: logger.Named("core")})
	rooms := room.New(room.Options{
		Sessions:        sessions,
		Core:            engine,
		Logger:          logger.Named("room"),
		TurnTimeout:     cfg.TurnTimeout,
		TimeoutStrikes:  cfg.TimeoutStrikes,
		DisconnectGrace: cfg.DisconnectGrace,
	})
	hub := ws.NewHub(ws.Deps{Config: cfg, Sessions: sessions, Rooms: rooms, Logger: logger.Named("ws")})
	// 房间把每次分发交给 hub；hub 负责按连接投递（Sink 契约：不阻塞、不回调）。
	rooms.SetSink(hub)
	files, err := fs.Sub(webFS, "web")
	if err != nil {
		// 编译期内嵌，取子目录失败只可能是构建配置被改坏。
		panic(fmt.Errorf("embed web: %w", err))
	}
	handler := httpapi.New(httpapi.Deps{
		Config:   cfg,
		Sessions: sessions,
		Rooms:    rooms,
		WS:       hub,
		Static:   files,
		Logger:   logger.Named("http"),
	})
	return handler, hub, rooms
}

// newLogger 按配置构造日志器（README §11：格式 json / console，级别 debug..error）。
func newLogger(cfg config.Config) (*zap.Logger, error) {
	encoder := zap.NewProductionEncoderConfig()
	encoder.EncodeTime = zapcore.ISO8601TimeEncoder
	options := []zap.Option{zap.AddStacktrace(zapcore.ErrorLevel)}
	var encoderInterface zapcore.Encoder
	if cfg.LogFormat == "console" {
		encoderInterface = zapcore.NewConsoleEncoder(encoder)
	} else {
		encoderInterface = zapcore.NewJSONEncoder(encoder)
	}
	core := zapcore.NewCore(encoderInterface, zapcore.Lock(os.Stderr), cfg.LogLevel)
	return zap.New(core, options...), nil
}
