# Touranki Server

幻想乡闘乱记的独立权威服务。服务端持有完整游戏状态、隐藏信息、随机流和规则判定；客户端只提交命令并接收观察者投影。

当前只有 `/api/system` 架构握手。房间、身份、重连和持久化尚未实现。

```bash
corepack enable
pnpm install
pnpm check
pnpm dev
```

共享类型由私有 GitHub Packages `@hustcateam/domain` 与 `@hustcateam/protocol` 提供。跨仓版本和工作入口见 [touranki-project](https://github.com/HustCAteam/touranki-project)。
