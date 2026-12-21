# mod_event_kafka · 开发与验证

## 先验证存储层

在根目录使用 C++17、CMake、CTest、Python 3 和 SQLite 开发库。以下在专用构建目录禁用 Kafka 依赖，不改变默认构建和其他构建目录。

~~~sh
build=$(mktemp -d "${TMPDIR:-/tmp}/outbox-build.XXXXXXXX")
cmake -S . -B "$build" -DBUILD_KAFKA_PIPELINE=OFF
cmake --build "$build" --parallel 2
ctest --test-dir "$build" --output-on-failure --no-tests=error
~~~

应看到 `ops_interop` 与 `drill_tools` 都通过。保留结果后清理本次 `$build`。如果 CTest 不识别选项，先核对本机 CMake 版本和 [CI 环境](../../.github/workflows/main.yml)。

## 示例改动 · 调整待发记录的过期判断

先读 [expire_ttl](../../src/kafka_outbox.cpp) 和[顺序用例](../../tests/test_ordering.cpp)。构造同一通话的队首和后继，再构造一个独立通话。

- 恰好达到 TTL 和严格超过 TTL 应区分。计时看 `eligible_at_ms`，后继不能因为排队时间长而提前过期。
- 死信队首继续挡住后继，其他通话可独立处理。验证重启后游标仍然正确，重试不会悄悄重置年龄。
- 对照[测试计划](../TEST-PLAN.md)补全依赖 Kafka 的回调路径。修改适配层还要验证 SDK 构建，离线两项不足以证明真实集群可用。

## 带 Git 历史复核

`bash ci/check-storage-upgrade.sh` 需要 Git 历史里的 `9a3b8c2`。它会编译两个实现，按两个方向切换并在临时数据库检查 `seed`、`expire`、`recover`、`verify`。仅有下载源码时记录这个缺口，不要伪造旧库验证。参见[升级脚本](../../ci/check-storage-upgrade.sh)和[实测范围](../STATUS.md)。

[查找源码](code-map.md) · [选择任务提示词](prompts.md)

[文档目录](README.md) · [项目约定](../../AGENTS.md) · [项目首页](../../README.md)
