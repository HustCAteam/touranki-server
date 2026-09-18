module touranki-server

go 1.27.1

require (
	github.com/coder/websocket v1.8.15
	go.uber.org/zap v1.28.0
	touranki-core v0.0.0
)

require go.uber.org/multierr v1.10.0 // indirect

replace touranki-core => ../touranki-core
