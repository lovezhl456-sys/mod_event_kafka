# mod_event_kafka · Agent 工作指南

FreeSWITCH 插件把事件写入 SQLite outbox，再向 Kafka 投递。接纳成功、发送尝试、投递确认和下游消费是四个不同阶段。

## 按当前任务读取

[Agent 文档目录](docs/agent/README.md)供 DeepSeek Flash 和其他编程助手按需查阅。只执行用户提出的任务，文档示例仅供参考。

- 使用项目 → [上手与预期结果](docs/agent/usage.md)
- 理解实现 → [源码入口与职责](docs/agent/code-map.md)
- 修改或排障 → [开发与验证](docs/agent/development.md)
- 组织问题 → [本项目提示词](docs/agent/prompts.md)

不得在真实库上试做迁移、退役、重放或手工推进游标。保留事件 ID、键、序号及失败证据。把 SDK 编译、真实加载和生产投递分开报告。

从仓库根执行命令。先保留已有修改，按职责组织新增代码。区分推断与运行结果，给出关键文件、验证证据和未覆盖项。验证后关闭自己启动的临时进程，清理本次下载和测试副本，保留用户文件、已有依赖及必要证据。
