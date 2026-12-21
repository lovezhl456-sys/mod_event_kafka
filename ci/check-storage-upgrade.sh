#!/usr/bin/env bash
# 比较两个实际的 SQLite 持久化实现，不连接 Kafka 或 FreeSWITCH。
set -euo pipefail
cd "$(dirname "$0")/.."
baseline=9a3b8c214c11bec0856210fef4375c42722fed32
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir "$work/baseline"
git archive "$baseline" include src/kafka_outbox.cpp | tar -xf - -C "$work/baseline"
compile() {
  "${CXX:-c++}" -std=c++17 -I"$1/include" tests/storage_compat.cpp \
    "$1/src/kafka_outbox.cpp" -lsqlite3 -o "$work/$2"
}
compile "$work/baseline" previous
compile . current

round_trip() {
  local database="$work/$1-$2.db"
  echo "storage $1 -> $2 -> $1 -> $2"
  "$work/$1" seed "$database"
  "$work/$2" expire "$database"
  "$work/$1" recover "$database"
  "$work/$2" verify "$database"
}
round_trip previous current
round_trip current previous
