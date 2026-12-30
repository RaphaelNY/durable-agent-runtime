# ADR-0010：持久性模型：进程崩溃 vs 掉电

- 日期：2026-12-08
- 状态：接受

## 背景

`journal.append(event)` 的返回值必须有明确语义：调用方拿到成功，到底意味着事件已经落到稳定存储，还是只进了页缓存？这决定了恢复时能假设什么，也决定 CP3/CP6 怎么测。

`kill -9` 只杀进程，内核页缓存仍在；掉电/内核崩溃才会丢掉未 fsync 的脏页。macOS 的 `File::sync_all()` 对应 `fsync`，不等于 `F_FULLFSYNC`。

## 选项

1. **A：只承诺进程崩溃安全**：append 返回 = 已 `write`；不保证 fsync。快，但掉电可能丢已 ack 的事件，和“durable runtime”的定位冲突。
2. **B：每条 append 后 fsync**：append 返回 = 事件已到稳定存储。契约简单，恢复容易；代价是每条事件一次 fsync，吞吐低。
3. **C：group commit**：批量 fsync，批次成功后才 ack；保留掉电安全，吞吐更高；实现复杂，需要队列、批次、失败传播。

## 决定

目标承诺：**对已 ack 的事件，掉电安全**。实现顺序 **B → C**。

### 1. append 契约

- `Durability::Durable`（默认）：`append` 在 `write` + fsync 成功后才返回。
- `Durability::GroupCommit(GroupCommitConfig)`：通过 `spawn_run_loop_with_durability` 启用单写者微批，同批多条事件经 `Journal::append_batch` 一次 fsync 成功后整批 ack；不允许部分 ack。
- 不提供生产用的 `NoFsync`。如果测试需要，命名为 `TestOnlyUnsafe`，只在测试构建/故障注入中使用，文档明确它不是持久性承诺。
- 只有 append 成功返回后，Engine 才能推进 run 或调用 activity。特别是：`ActivityScheduled` 必须先成功 append，才能调用对应 activity。

### 2. 平台

- Linux：`File::sync_all()`（`fsync`）。
- macOS：`fsync` 之后再 `fcntl(F_FULLFSYNC)`；只调 `sync_all()` 不够。
- 目录：创建 journal、rename checkpoint/snapshot 后，fsync 父目录。
- Windows：暂不支持掉电承诺；文档标注。

### 3. 失败语义

- fsync 失败 → `append` 返回错误；Engine 不推进 run；上层可重试或让 run 失败。
- fsync 失败后，文件尾部状态可能不确定；恢复按 CRC/截断处理，不假设最后一条成功。
- 尾部半条记录 → CRC/解析失败 → 截断到上一条完整记录。
- 中间损坏 → 报错停止，不能截断，否则会丢掉后面的有效事件。
- 恢复只接受连续前缀；出现 `seq` 缺口时，截断到缺口前。

### 4. group commit（单写者微批合并）

- **合并方式**：不引入独立的后台 leader 线程，也不跨 run 共享日志文件。每个 run 的单写者循环在收到首条外部输入后，在 `max_delay` 窗口内非阻塞/限时收集队列中已就绪的输入，单批最多 `max_batch_size` 条输入（`max_batch_size` 类型为非零整数，最小为 1）。
- **批内事件顺序**：状态机在内存中按输入顺序依次执行 `on_event`，把事件按 `[输入1, 命令..., 输入2, 命令...]` 排成连续序列调用 `Journal::append_batch`。因此文件写入顺序天然保持“命令紧随其输入事件”，掉电截断出的任意完整记录前缀都不会出现后一输入已落盘而前一输入命令缺失的状态，重放沿用 `replay` 的命令前缀匹配补写剩余 `pending_commands`。
- **一次写入一次刷盘**：`append_batch` 在写盘前先完成全部 `seq` 连续性与 64 KiB 上限校验及编码（校验失败文件零字节变化），拼成单个缓冲区执行一次 `write_all` + 一次 fsync，成功后才推进内存 `position` 与 `next_seqs`。
- **副作用顺序**：整批 fsync 成功后，循环按顺序统一调用 `sink`、武装定时器、派生活动任务，最后逐一向各 `RunHandle::send` 调用方发送 ack。任何 Activity 在其 `ActivityScheduled` 所在批次 fsync 成功前绝不派发。
- **非 `Input` 消息顺序**：收集中遇到 `TimerDue` 或 `Notify` 时停止收集并暂存该消息，待本批落盘并确认后再处理，保持队列 FIFO；`TimerDue` 本身也经 `append_batch` 一次刷盘。
- **背压与参数**：循环 `mpsc` 队列容量固定为 64，队列满时生产者等待，内存队列有界。`max_delay` 取 0 时只做非阻塞 drain，只合并入队时已就绪的消息，空闲到达的首条消息不额外等待。
- **单条失败隔离**：某条输入在事件准备阶段失败（如大载荷 blob 写入或摘要比对失败）时，该输入未写入任何字节、不占用 `seq`，直接向它自己的 `ack` 返回错误；同批其余输入继续正常提交。状态机 `on_event` 返回业务错误时，该输入事件仍随批写入以维持 `seq` 连续，该输入收到 `Err(RunError::Workflow)`，其余输入正常确认。
- **终止命令截断**：批内某输入产生 `CompleteRun` / `FailRun` 后，立即停止后续输入的状态机推进；排在终止输入之后的批内输入不写入日志，收到 `RunError::Closed`。
- **批次 fsync 失败语义**：向批内全部尚未回执的调用方返回同类别 Journal 错误（不部分 ack），随后终止循环任务（`JoinHandle` 返回 `Err`）。终止原因是状态机内存状态已随整批推进，只有丢弃内存循环并在重启后从已验证前缀重放，才能保证内存与磁盘一致。失败时文件偏移已退回批次起点，但磁盘可能已存在部分或全部完整记录，调用方拿到错误后不得假定事件一定未落盘；重启 `open` 按 CRC 与连续 `seq` 保留完整前缀并截断撕裂尾部。

### 5. 测试

- `Durable`/`GroupCommit` 下，`append` 直到 fsync 成功才返回；CP3/CP6 是 append 内部的写入边界，不是 API 可见状态。测试要能在 `write` 与 `fsync` 之间注入崩溃/丢页。
- `kill -9` 覆盖进程崩溃：页缓存仍在；已 ack 的事件应存在；未 ack 的事件可能也在（不能作为掉电证明）。
- 掉电语义用模拟磁盘：记录 `fsynced_offset`；崩溃时丢弃/撕裂 offset 之后的字节；再跑恢复。
- CP1/CP2/CP4/CP5/CP7/CP8：可用进程崩溃或模拟磁盘。
- CP3/CP6：必须用模拟磁盘覆盖“完整/缺失/半条”三种状态；`kill -9` 只能覆盖“完整”分支。
- CP2 的 torn write 用测试钩子写到一半后终止，或用模拟磁盘截断。
- CI 无法真掉电；nightly 用模拟磁盘 + `kill -9` 组合。

| 崩溃点 | `kill -9` | 模拟磁盘 | 说明 |
| --- | --- | --- | --- |
| CP1 | 是 | 可选 | 无写入，验证重放 |
| CP2 | 测试钩子 | 是 | 半条记录，验证截断 |
| CP3 | 仅覆盖“完整”分支 | 必需 | 缺失/半条只能模拟 |
| CP4 | 是 | 可选 | 调度事件已持久化 |
| CP5 | 是 | 可选 | 酒店已下单，验证幂等键 |
| CP6 | 仅覆盖“完整”分支 | 必需 | 缺失/半条退化到 CP5 |
| CP7 | 是 | 可选 | 索引领先 checkpoint |
| CP8 | 是 | 可选 | 临时文件半写 |

### 6. 文档措辞

- 可以说：“已 ack 的事件在 Linux 上掉电安全；macOS 使用 `F_FULLFSYNC` 后同样成立。”
- 不能说：“exactly-once”或“任何情况下不丢”。
- 必须说：“未 ack 的事件可能丢失；activity 至少一次执行，副作用靠幂等键收敛。”

## 后果

- `Durable` 路径实现简单，逐事件刷盘的恢复与崩溃注入断言直观；macOS 上每次 `F_FULLFSYNC` 成本高，并发写吞吐受单次刷盘延迟限制。
- `GroupCommit` 路径保持单写者循环与每 run 独立 journal 文件的布局，用“内存预先按批推进状态机 + 失败即终止循环重放”换取跨输入 fsync 摊薄，复杂度集中在循环批处理与回执管理。
- `GroupCommit` 的实测吞吐与恢复数据见 [P1_BENCHMARKS.md](../P1_BENCHMARKS.md)；`max_batch_size` / `max_delay` 需按目标延迟与并发度选取。
- macOS 掉电承诺依赖 `fsync` + `F_FULLFSYNC` 均已实现并跑过持久化测试。
- 崩溃矩阵的前提“调度事件先持久化再调用 activity”在两种模式下都成立：GroupCommit 下对应“批次整体刷盘成功后再派发”。

## 参考

- `docs/ARCHITECTURE.md` §4
- `docs/CONTRACTS.md` §7
- `docs/CRASH_MATRIX.md` 的 CP3/CP6
- GitHub issue #5
