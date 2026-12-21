# mod_event_kafka · 给编程助手的提示词

在项目根目录中使用。先让助手读 [AGENTS.md](../../AGENTS.md)，再选择一项。若助手无法访问仓库，先让它列出需要的最少文件和脱敏证据。不要把未执行的检查写成通过。

## 解释顺序

> 请先读根目录的 `AGENTS.md` 和 `docs/agent/usage.md`。请追踪一条事件从 PublishEvent 到 Kafka 回执的路径。分别指出编号分配、持久化、可以发送和推进游标的条件。只读分析，不连接生产服务。

## 排查积压

> 请先读根目录的 `AGENTS.md` 和 `docs/agent/code-map.md`。一条事件重启后仍处于 pending，同一通话的上一条已 dead。请说明应核对什么，怎样用临时数据区分退避、死信屏障与独立通话。禁止修改真实数据库。

## 改造与验证

> 请先读根目录的 `AGENTS.md` 和 `docs/agent/development.md`。如果我要调整过期策略，哪些判断必须保持不变？先写出卡在 TTL 边界、队首尚未确认、同库重开三组验收条件。待我说明新策略后再改实现。

[文档目录](README.md) · [项目约定](../../AGENTS.md) · [项目首页](../../README.md)
