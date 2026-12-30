# P1 基准数据：恢复时间与刷盘吞吐

本文记录 P1 验收要求的两组基准数据与复现方式。持久性与 group commit 机制契约见
[ADR-0010](decisions/0010-durability-model.md)，崩溃注入结果见 [CRASH_INJECTION.md](CRASH_INJECTION.md)。

## 1. 测试环境与复现命令

- 硬件：Apple M1，16 GiB 内存（内置 SSD，APFS）
- 系统：macOS 26.5.2
- 编译器与构建：`rustc 1.100.1`，`cargo bench` release 构建（`bench` profile）
- 持久性原语：每次 fsync 为 `File::sync_all()` + `fcntl(F_FULLFSYNC)`（见 `crates/engine/src/fsync.rs`）
- 复现命令：`cargo bench -p engine --bench p1_bench`
- 基准代码：[crates/engine/benches/p1_bench.rs](../crates/engine/benches/p1_bench.rs)（纯 std `Instant` 计时，`harness = false`，无外部基准框架依赖）

## 2. 恢复时间 vs journal 大小

构造单 run 真实合法日志：`seq 0` 为 `RunStarted`，后续全部为 256 字节内联载荷的 `SignalReceived`
（记录平均约 640 字节），工作流只累加计数、不产生命令。每档写满目标字节数后，先跑 1 轮预热，
再测 5 轮取中位数；每轮重新打开文件。

“端到端恢复”定义为 `Journal::open`（文件头校验、逐行 CRC、JSON 解析、序号连续校验、重建追加游标）+
`read_events`（已验证前缀读取与解码）+ `replay`（纯内存确定性重放状态机）三步之和。

| 目标大小 | 实际字节数 | 事件条数 | Journal::open (ms) | read_events (ms) | replay (ms) | 端到端恢复合计 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 KiB | 10,594 | 17 | 0.06 | 0.03 | 0.00 | 0.10 |
| 1 MiB | 1,052,778 | 1,642 | 2.58 | 1.91 | 0.01 | 4.50 |
| 100 MiB | 105,567,082 | 164,097 | 252.49 | 204.09 | 4.28 | 460.30 |

观察：

- 端到端恢复时间随日志字节数近似线性增长（约 4.4 ms / MiB）。
- 100 MiB 下状态机 `replay` 本身只占约 4.28 ms（<1%），恢复耗时集中在逐行读取、CRC32C 校验与
  JSON 反序列化（`open` 与 `read_events` 两次扫描各做了一遍）。后续若需要降低大日志恢复延迟，
  优先方向是避免 `open` 与 `read_events` 重复解码，或引入快照减少重放前缀长度，而非优化 `on_event`。

## 3. steps/s：每条 fsync（Durable） vs GroupCommit

- 负载：同一 run 上 32 个并发 tokio 任务同时调用 `RunHandle::send`，每轮共 1,600 步，跑 3 轮取 steps/s 中位数。
- 两种模式保证相同的持久性承诺：ack 返回时对应事件已完成 `fsync` + `F_FULLFSYNC`。
- `GroupCommit` 参数：`max_batch_size = 32`，`max_delay = 2 ms`，队列容量 64。
- `executor` 设为 `None`，活动命令仅通过空 `sink` 回调派发，排除外部活动执行耗时。

| 场景 | Durable steps/s | GroupCommit steps/s | 加速比 |
| --- | ---: | ---: | ---: |
| 0 命令/输入（每步 1 条事件，1 次 fsync） | 247 | 8,082 | 32.70x |
| 1 ScheduleActivity/输入（每步 2 条事件，Durable 2 次 fsync） | 133 | 8,203 | 61.75x |

观察：

- Durable 下 0 命令输入每步需 1 次 `F_FULLFSYNC`（约 4 ms/次），实测约 247 steps/s；每步 2 条事件需
  2 次 fsync，吞吐降到约 133 steps/s，几乎精确减半，符合“吞吐上限由单次刷盘延迟决定”的预期。
- GroupCommit 把并发输入与单步命令事件合进同一批后，单批一次 `F_FULLFSYNC` 摊薄到约 8,000 steps/s；
  2 事件/步场景加速比更高（61.75x），因为 Durable 基线每步多付了一次 fsync，而 GroupCommit 把命令事件
  一并并入批次。
- 该组数据对应高并发输入负载；若只有一个生产者串行等待每次 `send` 返回再发下一条，微批窗口内没有
  可合并的并发消息，GroupCommit 退化为接近逐批 1 条的处理方式，`max_delay` 窗口主要影响单步延迟。
