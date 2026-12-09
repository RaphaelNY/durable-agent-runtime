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

- `Durability::Durable`（P1 默认）：`append` 在 `write` + fsync 成功后才返回。
- `Durability::GroupCommit`（P1 后置）：`append` 入队；批次 fsync 成功后，整批一起 ack；不允许部分 ack。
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

### 4. group commit（P1 后置）

- 队列 + 批次；一个 leader 执行 fsync；成功后唤醒整批 waiter。
- 批次内任何失败 → 整批返回错误；不出现部分 ack。
- fsync 失败时，批次内可能已有部分记录落盘；它们不会被 ack，恢复按连续前缀截断。
- 批次大小/间隔可配置；需要背压，避免无界队列。
- Engine 必须等 `ActivityScheduled` 所在批次 fsync 成功后再调用 activity。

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

- B 先落地：实现简单，崩溃测试容易站住；吞吐会受 fsync 限制，需要数据。
- C 后置：实现复杂，但能给出 group commit vs per-append 的吞吐/尾延迟数据，是面试素材。
- macOS 的 `F_FULLFSYNC` 成本高，需要单独 benchmark；如果不实现，就不能承诺 macOS 掉电安全。
- 崩溃矩阵的前提“调度事件先持久化再调用 activity”正式成为契约。
- 需要后续验证：fsync 失败的恢复策略、group commit 的批次参数、目录 fsync 的平台差异。

## 参考

- `docs/ARCHITECTURE.md` §4
- `docs/CONTRACTS.md` §7
- `docs/CRASH_MATRIX.md` 的 CP3/CP6
- GitHub issue #5
