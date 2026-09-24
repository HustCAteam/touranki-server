# touranki-server

《幻想郷闘乱記》的 Go 联网服务：管理游客会话、房间、实时连接、重连补齐与超时托管。
所有游戏规则交给 `touranki-core`；Server 只负责网络、生命周期和隐私分发。

## 运行

要求 Go `1.27.1`，并将 `touranki-core` 放在本仓库的相邻目录：
`go.mod` 使用 `replace touranki-core => ../touranki-core`。在本仓库根目录执行：

```bash
go run ./cmd/touranki-server

# 或构建独立服务
go build ./cmd/touranki-server
```

默认监听 `:8080`；另开终端检查：`curl http://127.0.0.1:8080/healthz`。
修改监听地址可用 `TOURANKI_ADDR=127.0.0.1:8080 go run ./cmd/touranki-server`。

## 注意事项与已知限制

- 会话、房间和对局都在内存中；重启后丢失，不支持跨进程共享。
- 目前只有游客 token，没有账号登录或 token 自动过期；token 即身份，不能泄露或写入日志。
- 浏览器默认只允许同源请求；跨源直连需设置 `TOURANKI_ALLOWED_ORIGINS`，详见[配置说明](docs/server.md#启动)。
- 服务默认使用明文 HTTP；公网部署应由反向代理提供 HTTPS/WSS。
- 开局要求 3～8 人且全员准备；默认回合限时 60 秒，连续 3 个自己的回合超时会认输。
- Core 未完成的审判员规则、其他角色与 DLC 不会由 Server 补齐。

## 文档

- [文档导航](docs/README.md) · [配置、REST / WebSocket 与生命周期](docs/server.md)。
- [Core 引擎与限制](https://github.com/HustCAteam/touranki-core/blob/go_dev_core/docs/engine.md) · [Web 客户端](https://github.com/HustCAteam/touranki-web/blob/main/README.md)。
