cmake_minimum_required(VERSION 3.16)
project(mod_event_kafka_outbox CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(BUILD_KAFKA_PIPELINE "Build the Kafka pipeline, probes and drills" ON)
option(ENABLE_SANITIZERS "Instrument both the core and test executables" ON)

find_package(SQLite3 REQUIRED)
find_package(Python3 COMPONENTS Interpreter REQUIRED)
enable_testing()

if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/legacy_outbox.sql")
  message(FATAL_ERROR "Missing legacy outbox fixture. Check the source archive or Docker context.")
endif()

# 持久化和旧库迁移可脱离生产者验证。完整构建仍把同一份对象文件打入原静态库。
add_library(event_kafka_outbox OBJECT src/kafka_outbox.cpp)
target_include_directories(event_kafka_outbox PUBLIC include)
if(TARGET SQLite3::SQLite3)
  target_link_libraries(event_kafka_outbox PUBLIC SQLite3::SQLite3)
else()
  target_link_libraries(event_kafka_outbox PUBLIC SQLite::SQLite3)
endif()
if(ENABLE_SANITIZERS)
  target_compile_options(event_kafka_outbox PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(event_kafka_outbox PUBLIC -fsanitize=address,undefined)
endif()

add_executable(test_ops_interop tests/test_ops_interop.cpp)
target_link_libraries(test_ops_interop PRIVATE event_kafka_outbox)
add_test(NAME ops_interop COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_ops_interop.py $<TARGET_FILE:test_ops_interop>)
add_test(NAME drill_tools COMMAND ${Python3_EXECUTABLE} -m unittest discover
  -s ${CMAKE_CURRENT_SOURCE_DIR}/tests -p test_*.py -v)
set_tests_properties(drill_tools ops_interop PROPERTIES TIMEOUT 120)

if(NOT BUILD_KAFKA_PIPELINE)
  return()
endif()

find_package(PkgConfig REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka>=2.0.2)
find_package(Threads REQUIRED)
add_library(event_kafka_core STATIC src/kafka_pipeline.cpp)
target_link_libraries(event_kafka_core PUBLIC event_kafka_outbox PkgConfig::RDKAFKA Threads::Threads)

add_executable(test_outbox tests/test_outbox.cpp)
target_link_libraries(test_outbox PRIVATE event_kafka_core)
add_test(NAME outbox COMMAND test_outbox)

add_executable(test_pipeline_smoke tests/test_pipeline_smoke.cpp)
target_link_libraries(test_pipeline_smoke PRIVATE event_kafka_core)

add_executable(test_pipeline_drill tests/test_pipeline_drill.cpp)
target_link_libraries(test_pipeline_drill PRIVATE event_kafka_core)

add_executable(record_probe tests/record_probe.cpp)
target_link_libraries(record_probe PRIVATE PkgConfig::RDKAFKA)

add_executable(test_ordering tests/test_ordering.cpp)
target_link_libraries(test_ordering PRIVATE event_kafka_core)
add_test(NAME ordering COMMAND test_ordering)

add_executable(test_ordering_drill tests/test_ordering_drill.cpp)
target_link_libraries(test_ordering_drill PRIVATE event_kafka_core)
add_executable(order_readback tests/order_readback.cpp)
target_link_libraries(order_readback PRIVATE PkgConfig::RDKAFKA)
set_tests_properties(outbox ordering PROPERTIES TIMEOUT 120)
