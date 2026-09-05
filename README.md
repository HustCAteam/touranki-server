# Touranki Server

幻想乡闘乱记的独立权威服务。服务端持有完整游戏状态、隐藏信息、随机流和规则判定；客户端只提交命令并接收观察者投影。

当前支持 `/api/system` 以及独立四人机器人 Demo：`POST /api/demo/session` 开局，`GET /api/demo/session` 恢复，`POST /api/demo/command` 提交行动。
Demo 使用 HTTP-only Cookie 固定人类席位、gameId/revision 校验与观察者白名单；机器人在服务端完成行动。
真人房间、账号与持久化尚未实现；本机内存会话闲置两小时失效，最多 128 局。
运行完整 Demo 见总控仓的 `docs/DEMO.md` 和 `scripts/demo.mjs`。

```bash
corepack enable
pnpm install
pnpm check
pnpm dev
```

共享类型由私有 GitHub Packages `@hustcateam/domain` 与 `@hustcateam/protocol` 提供。跨仓版本和工作入口见 [touranki-project](https://github.com/HustCAteam/touranki-project)。
