# mod_event_kafka · 源码地图

**一次事件的生命周期**。FreeSWITCH 适配层序列化事件，将载荷与键交给 `enqueue`。调用线程等待 SQLite 事务提交。后台线程轮询到期记录和投递回调。若投递结果未知，重试可能产生重复，消费端应按稳定的 `x-fs-event-id` 去重。

本插件为同一主题和通话分配接纳序号，序号表达 SQLite 接纳顺序，不能用来推断 FreeSWITCH 内部生成顺序。`mem-queue-max` 为历史兼容项，查容量时看实际行数、字节与持久化约束。详见[设计](../DESIGN.md)和[可靠性边界](../RELIABILITY.md)。

## 从问题定位文件

| 环节 | 首先阅读 | 需要保住的行为 |
| --- | --- | --- |
| 接纳 | [PublishEvent](../../mod_event_kafka.cpp) → [KafkaPipeline::enqueue](../../src/kafka_pipeline.cpp) → [Outbox::insert_pending](../../src/kafka_outbox.cpp) | 返回成功前提交事件与适用的通话游标。事务失败不占序号。只看到事件 ID 还不能判定入库成功 |
| 队首与过期 | [存储接口](../../include/kafka_outbox.hpp) · [顺序契约](../STRICT-CALL-ORDER.md) | 按 `(topic, Channel-Call-UUID)` 的事务接纳顺序处理。缺少通话 ID 时无此分组保证。过期只适用于已可投递的待发记录 |
| 重试与确认 | [发送与回调](../../src/kafka_pipeline.cpp) 的 `on_delivery`、`settle_send_failure` → [顺序用例](../../tests/test_ordering.cpp) | 失败重试保留事件 ID、键与序号。死信队首仍阻塞后继，确认成功才推进游标。回执不明可能重复，消费端按稳定 ID 去重 |
| 兼容与恢复 | [旧表结构](../../tests/fixtures/legacy_outbox.sql) → [跨版本用例](../../tests/storage_compat.cpp) · [离线运维工具](../../scripts/outbox_ops.py) | 分开验证新读旧、旧读新、重开后阻塞与恢复。保留失败样本，不得手工推进游标或删库掩盖故障 |

不得在真实库上试做迁移、退役、重放或手工推进游标。保留事件 ID、键、序号及失败证据。把 SDK 编译、真实加载和生产投递分开报告。

[上手示例](usage.md) · [开发与验证](development.md)

[文档目录](README.md) · [项目约定](../../AGENTS.md) · [项目首页](../../README.md)
