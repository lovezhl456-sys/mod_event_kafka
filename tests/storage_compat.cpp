// 编译两份相同的调用代码，分别链接公开版和候选版核心。每一阶段都跨进程重开同一份隔离库。
#include "kafka_outbox.hpp"

#include <iostream>
#include <stdexcept>
#include <string>

using event_kafka::Outbox;
using event_kafka::OutboxRecord;
using event_kafka::OutboxState;
using event_kafka::wall_now_ms;

namespace {
constexpr int64_t ttl_ms = 60000;
void require(bool ok, const std::string& reason) {
  if (!ok) throw std::runtime_error(reason);
}

void seed(Outbox& box) {
  std::string error;
  for (int n = 0; n < 3; ++n) {
    OutboxRecord row;
    row.event_id = "id" + std::to_string(n);
    row.topic = "test";
    row.call_uuid = row.msg_key = "same-call";
    row.payload = "payload-" + row.event_id;
    row.created_at_ms = row.next_attempt_at_ms = wall_now_ms() - 2 * ttl_ms;
    int64_t sequence = -1;
    require(box.insert_pending(row, error, &sequence), error);
    require(sequence == n, "wrong admission sequence");
  }
}

void check_barrier(Outbox& box) {
  OutboxRecord row;
  require(box.get("id0", row) && row.state == OutboxState::Dead && row.last_error == "expired_ttl",
          "expired head was not retained");
  for (const auto* id : {"id1", "id2"})
    require(box.get(id, row) && row.state == OutboxState::Pending, "successor expired");
  require(box.fetch_due(wall_now_ms() + 1000, 10).empty(), "successor crossed the barrier");
}

void recover(Outbox& box) {
  check_barrier(box);
  std::string error;
  require(box.retry_dead("id0", error), error);
  require(box.expire_ttl(wall_now_ms(), ttl_ms, error) == 1, "retry must not reset age");
  check_barrier(box);
  // 模拟人工恢复窗口，逐一 ACK，不在窗口内重复执行过期扫描。
  require(box.retry_dead("id0", error), error);
  for (int n = 0; n < 3; ++n) {
    const std::string id = "id" + std::to_string(n);
    const auto due = box.fetch_due(wall_now_ms() + 1000, 10);
    require(due.size() == 1 && due.front().event_id == id && due.front().call_seq == n &&
            due.front().payload == "payload-" + id, "payload or delivery order changed");
    require(box.mark_in_flight(id, error), error);
    require(box.mark_acked(id, error), error);
  }
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  try {
    std::string error;
    const std::string stage = argv[1];
    Outbox box(argv[2], 100, 1024 * 1024);
    require(box.open(error), error);
    if (stage == "seed") {
      seed(box);
    } else if (stage == "expire") {
      require(box.expire_ttl(wall_now_ms(), ttl_ms, error) == 1, "expected one expired head");
      check_barrier(box);
    } else if (stage == "recover") {
      recover(box);
    } else if (stage == "verify") {
      const auto stats = box.stats();
      require(stats.dead == 0 && stats.in_flight == 0 && stats.pending == 0,
              "event remained after ACK and restart");
    } else {
      return 2;
    }
    std::cout << stage << " passed\n";
  } catch (const std::exception& problem) {
    std::cerr << problem.what() << '\n';
    return 1;
  }
}
