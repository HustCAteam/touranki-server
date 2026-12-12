// Command touranki-server 组装并运行权威服务（docs/server.md）。
//
// 注意事项：本文件只做装配 —— 配置、日志、Core、房间管理器、WebSocket hub 与
// HTTP 路由。任何游戏规则都不属于这里。
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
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
	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // WebSocket 与长轮询需要不设上限；单条 HTTP 由 handler 自行控制。
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	logger.Info("server listening", zap.String("addr", cfg.Addr), zap.Strings("allowed_origins", cfg.AllowedOrigins))
	serveErr := serve(ctx, server, rooms)
	stop()

	logger.Info("shutdown requested")
	drainCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	httpErr, wsErr := shutdown(drainCtx, server, hub, rooms)
	cancel()
	if httpErr != nil {
		logger.Warn("http shutdown did not finish cleanly", zap.Error(httpErr))
	}
	if wsErr != nil {
		logger.Warn("websocket drain did not finish cleanly", zap.Error(wsErr))
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		logger.Error("server failed", zap.Error(serveErr))
		os.Exit(1)
	}
}

// 即使关闭回合计时，也要定期回收房间。循环退出即停止 Tick，不留下阻塞在 ticker.C 的协程。
func serve(ctx context.Context, server *http.Server, rooms *room.Manager) error {
	serving := make(chan error, 1)
	go func() { serving <- server.ListenAndServe() }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case err := <-serving:
			return err
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			rooms.Tick(time.Now())
		}
	}
}

// 升级后的连接不归 http.Server 管理。两路同时停止接入并共用排空期限。
func shutdown(ctx context.Context, server *http.Server, hub *ws.Hub, rooms *room.Manager) (httpErr, wsErr error) {
	var draining sync.WaitGroup
	draining.Go(func() { httpErr = server.Shutdown(ctx) })
	draining.Go(func() { wsErr = hub.Shutdown(ctx) })
	rooms.Close()
	draining.Wait()
	return httpErr, wsErr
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
	turnTimeout := cfg.TurnTimeout
	if turnTimeout == 0 {
		// config.Load 已为未设置的环境变量填入默认值；room.New 用负数表示关闭。
		turnTimeout = -1
	}
	rooms := room.New(room.Options{
		Sessions:        sessions,
		Core:            engine,
		Logger:          logger.Named("room"),
		TurnTimeout:     turnTimeout,
		TimeoutStrikes:  cfg.TimeoutStrikes,
		DisconnectGrace: cfg.DisconnectGrace,
	})
	hub := ws.NewHub(ws.Deps{Config: cfg, Sessions: sessions, Rooms: rooms, Logger: logger.Named("ws")})
	// 房间把每次分发交给 hub；hub 负责按连接投递（Sink 契约：不阻塞、不回调）。
	rooms.SetSink(hub)
	handler := httpapi.New(httpapi.Deps{
		Config:   cfg,
		Sessions: sessions,
		Rooms:    rooms,
		WS:       hub,
		Logger:   logger.Named("http"),
	})
	return handler, hub, rooms
}

// newLogger 按配置构造日志器（docs/server.md：格式 json / console，级别 debug..error）。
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
