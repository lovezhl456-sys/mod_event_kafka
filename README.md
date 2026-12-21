# mod_event_kafka
FreeSWITCH Kafka 插件

本插件用于将 FreeSWITCH 事件发布到 Kafka。FreeSWITCH 在事件回调中执行 `enqueue`，等 SQLite 事务提交后才返回接纳成功。后台线程再把符合条件的记录投递到 Kafka。排查时分别核对本地接纳、Kafka 回执和下游消费。服务中断后的恢复范围见[可靠性边界](docs/RELIABILITY.md)。

文档从 [docs/README.md](docs/README.md) 开始。排查故障先看 [覆盖矩阵](docs/FAULT-SCENARIOS.md)，运行演练看 [演练手册](docs/DRILL-RUNBOOK.md)，已跑结果与历史证据只在 [STATUS](docs/STATUS.md) 维护。

[Agent 文档](docs/agent/README.md) · [项目约定](AGENTS.md) · [可直接使用的提示词](docs/agent/prompts.md)

在编程工具中打开项目根目录，使用 DeepSeek Flash 等模型时，先让助手读取 `AGENTS.md`。用临时 SQLite 夹具检查排队、过期和通话内顺序，再决定是否需要运行完整流水线。

当前测试不能穷尽故障，也不代表已在云 Kafka 发布期间验证。默认 2 分钟 TTL 会使已经可投递的旧头部或无分组 pending 行过期；排在未完成头部后面的后续事件不过期。过期不是补发成功。

配置文件为 `event_kafka.conf.xml`，原有键名保持不变。新增的可选参数：`outbox-path`、`mem-queue-max`、`outbox-max-rows`、`message-timeout-ms`、`enable-idempotence`、`security-protocol`、`ssl-ca-location`。实验室拨测示例见 `lab/event_kafka.fs.conf.xml`。

```xml
<configuration name="event_kafka.conf" description="Kafka Event Configuration">
	<settings>
		<param name="bootstrap-servers" value="localhost:9092"/>
		<param name="topic" value="kafa-topic-name" /> 
		<param name="username" value="" />
		<param name="password" value="" />
		<param name="buffer-size" value="256" /> 
		<param name="compression" value="snappy"/>
		<param name="event-filter" value=""/> 
	</settings>
 </configuration>
```
然后在 `modules.conf.xml` 中加入以下条目，让模块随 FreeSWITCH 自动加载：

```xml
 <load module="mod_event_kafka"/>
```



# 构建

开发容器中的 Debian 9 配置是历史环境，不作为当前依赖锁定。无 FS 头文件时可先构建 core 测试；依赖与 Docker 替代构建见 [测试计划](docs/TEST-PLAN.md)。

## 独立检查 SQLite 队列

本机仅有 C++17、CMake、SQLite 开发库和 Python 3 时，可以单独验证队列存储及离线运维工具。下面的构建目录与默认构建分开，避免 CMake 缓存让后续构建少编译 Kafka 目标。

```sh
cmake -S . -B build-outbox -DBUILD_KAFKA_PIPELINE=OFF
cmake --build build-outbox --parallel 2
(cd build-outbox && ctest --output-on-failure)
```

`ops_interop` 检查旧库迁移后 C++ 实际读写，`drill_tools` 运行离线 Python 检查。两者使用 [同一旧库定义](tests/fixtures/legacy_outbox.sql)，不互相导入测试用例。默认开启 `BUILD_KAFKA_PIPELINE`，完整构建仍需 librdkafka 2.0.2 或更高版本，并保留原 `event_kafka_core` 静态库、顺序检查和演练入口。独立检查不覆盖消息投递或真实集群。

在包含 Git 历史的检出目录中运行 `bash ci/check-storage-upgrade.sh`，以当前版本与 [9a3b8c2](https://github.com/lovezhl456-sys/mod_event_kafka/tree/9a3b8c214c11bec0856210fef4375c42722fed32) 分别编译同一个独立调用方。两种先后顺序都在临时库写入同一通话的三条事件，换版本检查队首过期、重启后阻塞、恢复和顺序确认，再换回检查无残留。该流程验证本地 SQLite 格式和投递顺序，无需 Kafka 或真实通话。

[GitHub Actions](.github/workflows/main.yml) 同时保留完整流水线和 FreeSWITCH SDK 编译。两组 C++ 存储测试为每个进程创建独立临时目录，并行运行不共用测试数据库。

## 手动构建

### 安装依赖
```bash
sudo apt-get install libfreeswitch-dev
sudo apt-get install build-essential pkg-config 
sudo apt-get install librdkafka-dev libsqlite3-dev libz-dev libssl-dev
```

### 构建

```
make
make install
```

`librdkafka` 必须支持 `rd_kafka_producev` 与消息头（建议使用发行版支持的 1.x/2.x 并核对所用 API；Debian 9 自带的 0.9.3 过旧）。

单元测试（不依赖 FreeSWITCH 头文件；core 与测试程序均启用 ASan/UBSan）：

```
cmake -S . -B build && cmake --build build && ctest --test-dir build --output-on-failure
```

