# P1 崩溃注入覆盖矩阵

本文记录 P1 第 5 步的子进程崩溃注入机制、20 个写入边界与验收结果。机制的写入顺序依据见
[ADR-0008](decisions/0008-payload-and-blob.md)、[ADR-0010](decisions/0010-durability-model.md)
与 [CONTRACTS.md](CONTRACTS.md) §4/§5。

## 1. 注入机制

- `crates/engine/Cargo.toml` 定义 `test-hooks` feature；关闭时 `test_hooks::crash_point`
  编译为内联空操作，正常构建不读取环境变量、不产生分支开销。
- 启用 `test-hooks` 后，子进程测试 `crash_child` 根据环境变量
  `DAR_CRASH_SCENARIO`、`DAR_CRASH_POINT`、`DAR_CRASH_DIR` 运行真实事件循环。
- 写入路径执行到指定边界时调用 `crash_point`：向 stdout 打印 `CRASH_READY <point>` 并永久睡眠，
  父进程收到标记后调用 `Child::kill` 发送 `SIGKILL`（Linux/macOS 上即 `kill -9`）。
- 钩子不主动退出、不执行 `Drop`，崩溃瞬间的磁盘状态只包含该边界之前已完成的写入。
- 父进程用同一目录重新打开 `Journal` 与 `BlobStore`，通过真实运行时恢复并断言日志、blob、
  幂等键与挂起语义。`kill -9` 保留内核页缓存；CP3/CP6 的掉电“缺失/半条”分支仍由
  [journal.rs](../crates/engine/tests/journal.rs) 中的模拟磁盘测试覆盖。

### 运行方式

```bash
# 每个崩溃点执行 1 次（默认快速检查）
cargo test -p engine --features test-hooks --test crash_injection

# 20 个崩溃点 × 100 次循环验收
DAR_CRASH_ITERATIONS=100 cargo test -p engine --features test-hooks \
  --test crash_injection -- --test-threads=1
```

测试文件：[crash_injection.rs](../crates/engine/tests/crash_injection.rs)。

## 2. 覆盖矩阵

所有场景的恢复断言都包含：日志可重新打开且为连续前缀、恢复后 run 只完成一次、同一步骤复用的
幂等键等于 `derive(run_id, step_id)`，且不存在指向缺失或损坏 blob 的引用。

| # | 崩溃点名称 | 崩溃边界 | 崩溃后持久状态 | 恢复后验证 |
| --- | --- | --- | --- | --- |
| 1 | `blob_tmp_written` | 大参数临时文件 `write_all` 后、文件 fsync 前 | 日志只有 `RunStarted`；目标 blob 不存在 | 补写 `ActivityScheduled`，复用参数 blob 完成 run，无悬空引用 |
| 2 | `blob_tmp_synced` | 临时文件 fsync 后、rename 前 | 日志只有 `RunStarted`；目标 blob 不存在 | 同上 |
| 3 | `blob_renamed` | rename 后、父目录 fsync 前 | 日志只有 `RunStarted`；目标 blob 为孤儿文件 | 复用已落盘 blob 补写事件并完成 run |
| 4 | `blob_synced` | 父目录 fsync 后、`BlobStore::put` 返回前 | 日志只有 `RunStarted`；目标 blob 为孤儿文件 | 同上 |
| 5 | `params_blob_before_schedule_event_append` | 大参数 blob 已落盘、`ActivityScheduled` 追加前 | 日志只有 `RunStarted`；目标 blob 为孤儿文件 | 重放补写 `ActivityScheduled(params_ref)`，blob 内容与摘要一致 |
| 6 | `result_blob_before_return` | 结果 blob 已落盘、执行器返回 `StoredPayload::Blob` 前 | 日志为 `RunStarted` + `ActivityScheduled`；结果 blob 存在 | 恢复重发活动，写入 `ActivityCompleted(result_ref)` 并完成 run |
| 7 | `activity_completed_blob_before_event_append` | 结果 blob 已校验、`ActivityCompleted` 追加前 | 日志同 #6 | 同上 |
| 8 | `activity_completed_event_after_append` | `ActivityCompleted` 刷盘后、`Workflow::on_event` 前 | 日志为 `RunStarted` + `ActivityScheduled` + `ActivityCompleted` | 重放复用完成事件，活动不再执行，补写 `RunCompleted` |
| 9 | `activity_attempt_before_execute` | 执行器首次尝试开始前 | 日志为 `RunStarted` + `ActivityScheduled` | 恢复以同一幂等键、`attempt=1` 重发并完成 |
| 10 | `activity_timeout_before_retry` | 单次超时判定后、退避等待前 | 日志同 #9，无 `ActivityFailed` | 恢复以同一幂等键重发并完成 |
| 11 | `activity_retry_backoff_before_sleep` | 可重试错误判定后、退避 sleep 前 | 日志同 #9，重试未落盘任何事件 | 恢复以同一幂等键重发并完成 |
| 12 | `activity_retry_backoff_after_sleep` | 退避 sleep 后、`attempt` 递增前 | 日志同 #9 | 同上 |
| 13 | `activity_exhausted_before_failed_result` | 尝试次数耗尽、返回 `Failed` 前 | 日志同 #9，无 `ActivityFailed` | 恢复以同一幂等键重发并完成 |
| 14 | `activity_suspended_before_return` | `NonIdempotentWrite` 结果未知、返回 `Suspended` 前 | 日志同 #9，无终止事件 | 恢复只发送 `ActivitySuspended`，不重新执行活动，不写日志 |
| 15 | `timer_set_after_append_before_arm` | `TimerSet` 刷盘并通知 `sink` 后、登记等待任务前 | 日志为 `RunStarted` + `TimerSet` | 恢复重新登记等待任务，到期只写一次 `TimerFired` 并完成 run |
| 16 | `timer_due_before_fired_event_append` | 定时器到期、`TimerFired` 追加前 | 日志为 `RunStarted` + `TimerSet` | 恢复把已到期定时器立即触发，只写一次 `TimerFired` |
| 17 | `timer_fired_event_after_append` | `TimerFired` 刷盘后、`Workflow::on_event` 前 | 日志为 `RunStarted` + `TimerSet` + `TimerFired` | 重放消费 `TimerFired`，补写 `RunCompleted`，无重复 `TimerFired` |
| 18 | `schedule_event_before_append` | `ActivityScheduled` 追加前（内联参数） | 日志只有 `RunStarted` | 重放补写调度事件，活动以同一幂等键执行一次并完成 |
| 19 | `schedule_event_after_append_before_dispatch` | `ActivityScheduled` 刷盘后、`sink` 与执行器派发前 | 日志为 `RunStarted` + `ActivityScheduled` | 恢复从 `pending_activities` 重发，活动以同一幂等键执行一次 |
| 20 | `completion_event_before_append` | `RunCompleted` 追加前 | 日志为 `RunStarted` + `ActivityScheduled` + `ActivityCompleted` | 重放生成待补写 `CompleteRun`，写入 `RunCompleted` 且活动不重新执行 |

### CI 运行

- PR / push 冒烟子集：`.github/workflows/ci.yml` 的 `cargo test --workspace --all-features` 启用了
  `test-hooks`，以默认 `DAR_CRASH_ITERATIONS=1` 运行全部 20 个崩溃点。
- Nightly 全量矩阵：`.github/workflows/crash-matrix.yml` 每天 02:17（Asia/Shanghai，18:17 UTC）
  以 `DAR_CRASH_ITERATIONS=100` 串行跑完全部 20 点（共 2000 次子进程 `kill -9`），无论成败都通过
  `crash-matrix-report` artifact 上传完整日志与 `summary.txt`（含崩溃点数、每点次数、退出码与测试统计行）。
  也可在 Actions 页面通过 `workflow_dispatch` 手动触发。

## 3. 验收记录

- 日期：2026-12-30
- 命令：`DAR_CRASH_ITERATIONS=100 cargo test -p engine --features test-hooks --test crash_injection -- --test-threads=1`
- 规模：20 个崩溃点 × 100 次 = 2000 次子进程 `kill -9`
- 结果：20 个崩溃点测试全部通过，不变量违反 0 次；测试耗时 81.15 秒
