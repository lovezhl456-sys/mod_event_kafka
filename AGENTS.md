# mod_event_kafka 使用与开发指南

本仓把 FreeSWITCH 事件先持久化到 SQLite outbox，再异步发往 Kafka。给 DeepSeek Flash 等助手排障时，先说明看到了接纳成功、发送尝试、投递回调还是下游消费记录。只提供脱敏状态、相对次序与计数。

## 用空白夹具认识数据

在仓库根使用 Python 3、SQLite 命令行和 Bash。下面只创建一个临时的旧版空库，随后只读查看。无须运行电话或 Kafka 服务。

~~~sh
sample=$(mktemp -d)
sqlite3 "$sample/legacy.db" < tests/fixtures/legacy_outbox.sql
python3 scripts/outbox_ops.py inspect "$sample/legacy.db"
~~~

预期 `schema` 为 0、`states` 为空、`payload_bytes` 为 0。对已有库先读[运维手册](docs/OUTBOX-OPERATIONS.md)。`inspect` 用只读连接。迁移、退役和重放涉及真实状态，需要单独授权和操作条件，不能在运行库上尝试修复。

## 沿一条事件定位

| 环节 | 首先阅读 | 需要保住的行为 |
| --- | --- | --- |
| 接纳 | [PublishEvent](mod_event_kafka.cpp) → [KafkaPipeline::enqueue](src/kafka_pipeline.cpp) → [Outbox::insert_pending](src/kafka_outbox.cpp) | 返回成功前提交事件与适用的通话游标。事务失败不占序号。只看到事件 ID 还不能判定入库成功 |
| 队首与过期 | [存储接口](include/kafka_outbox.hpp) · [顺序契约](docs/STRICT-CALL-ORDER.md) | 按 `(topic, Channel-Call-UUID)` 的事务接纳顺序处理。缺少通话 ID 时无此分组保证。过期只适用于已可投递的待发记录 |
| 重试与确认 | [发送与回调](src/kafka_pipeline.cpp) 的 `on_delivery`、`settle_send_failure` → [顺序用例](tests/test_ordering.cpp) | 失败重试保留事件 ID、键与序号。死信队首仍阻塞后继，确认成功才推进游标。回执不明可能重复，消费端按稳定 ID 去重 |
| 兼容与恢复 | [旧表结构](tests/fixtures/legacy_outbox.sql) → [跨版本用例](tests/storage_compat.cpp) · [离线运维工具](scripts/outbox_ops.py) | 分开验证新读旧、旧读新、重开后阻塞与恢复。保留失败样本，不得手工推进游标或删库掩盖故障 |

## 按改动选择验证

存储与运维工具先跑下列命令。需要 C++17、CMake 与 CTest（CI 所用环境见下方链接）、Python 3、SQLite 开发库。最后一条还需要完整 Git 历史中的 `9a3b8c2`。使用独立构建目录，避免缓存让后续完整构建漏掉 Kafka 目标。

~~~sh
build=$(mktemp -d)
cmake -S . -B "$build" -DBUILD_KAFKA_PIPELINE=OFF
cmake --build "$build" --parallel 2
ctest --test-dir "$build" --output-on-failure --no-tests=error
bash ci/check-storage-upgrade.sh
~~~

- `ops_interop` 和 `drill_tools` 应通过。升级脚本在新旧实现之间双向切换，同一临时库依次完成 `seed`、`expire`、`recover`、`verify`。
- 修改发送、重试或回调时，另按[测试计划](docs/TEST-PLAN.md)启用默认流水线和 librdkafka。修改 FreeSWITCH 适配层再核对 [SDK 构建](.github/workflows/main.yml)。报告明确区分离线存储、真实 SDK 编译、加载和集群演练。配置和容量见[设计说明](docs/DESIGN.md)。[历史状态](docs/STATUS.md)按实测范围引用。

> 示例任务　同一通话第二条事件一直处于 `pending`，第一条已变为 `dead`。请沿当前游标、TTL 和确认事务解释原因，给出重启前后都应保留的证据。只使用临时库。
