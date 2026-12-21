# mod_event_kafka · 上手与示例

## 从旧版空表开始

在仓库根用 Bash、Python 3 和 SQLite 命令行。只创建本轮的临时库。不要求安装 FreeSWITCH、Kafka 或提供业务数据。

~~~sh
sample=$(mktemp -d "${TMPDIR:-/tmp}/outbox-demo.XXXXXXXX")
sqlite3 "$sample/legacy.db" < tests/fixtures/legacy_outbox.sql
python3 scripts/outbox_ops.py inspect "$sample/legacy.db"
~~~

[旧库夹具](../../tests/fixtures/legacy_outbox.sql) 只定义表。预期 `schema` 为 0、`states` 为 `{}`、`payload_bytes` 为 0。这能确认检查工具可以读取旧表，尚未检查迁移、发送和恢复。

## 如何看待一个未完成的事件

- 先确认异常处于哪个阶段。即使已有事件 ID，插入事务也可能被拒绝。`enqueue` 成功表示 SQLite 已提交，之后还要看投递回调和消费证据。
- 已分组时按主题和通话标识看队首。后续事件暂时不能发送时，先检查是否有未确认或死信的队首，保留现场。
- [运维工具](../../scripts/outbox_ops.py) 的 `inspect` 使用只读连接。其他操作条件见[运维手册](../OUTBOX-OPERATIONS.md)。只对已授权的数据做检查，绝不覆盖原库。

复核后只清理本次 `$sample`。修改存储逻辑前继续看[开发验证](development.md)。

[查找源码](code-map.md) · [继续验证](development.md)

[文档目录](README.md) · [项目约定](../../AGENTS.md) · [项目首页](../../README.md)
