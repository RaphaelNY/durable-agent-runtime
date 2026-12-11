# ADR-0008：Payload 内联阈值与内容寻址 Blob

- 日期：2026-12-11
- 状态：接受

## 背景

`ActivityScheduled` 的参数、`ActivityCompleted` 的结果需要持久化，并在重放时交还给纯同步的 `Workflow::on_event`。约束：

- ADR-0007 规定单条 Journal 记录上限 64 KiB，超过走 blob。
- Workflow 不能直接读盘，重放时由 Engine 提供完整结果字节。
- 崩溃恢复时，已提交的 Journal 事件绝不能引用尚未落盘的 blob。

## 选项

1. **全部内联进 Journal**：实现最简，无外部文件依赖；长工具输出（网页、编译日志）会撑大 Journal、触碰 64 KiB 上限并拖慢重放。
2. **全部走外部 blob**：Journal 最小；每次小结果都要多一次文件写入与 fsync，重放 I/O 放大。
3. **小结果内联 + 大结果走内容寻址 blob**：兼顾重放性能与日志体积，代价是维护 blob 目录与孤儿清理。

## 决定

选 3。

### 1. Digest 与 BlobRef 表示

- 哈希算法固定为 **BLAKE3-256**（纯 Rust 实现，32 字节）；wire format 为 64 字符小写十六进制字符串。算法变更必须升版本，不静默切换。
- `ActivityCompleted.result_digest` = 结果原始字节的 BLAKE3-256。
- `BlobRef` 结构：`{ digest: Digest, size: u64 }`，不存绝对路径。
- 磁盘布局：`blobs/blake3/<hex[0..2]>/<hex[2..4]>/<hex>`；两级前缀目录避免单目录文件过多。
- `result_inline: Option<Vec<u8>>` 在 JSON 中用 base64 字符串编码；`result_inline` 与 `result_ref` 二者必有其一。

### 2. 内联阈值

- 原始结果 **≤ 8 KiB（8192 字节）**：写入 `result_inline`，`result_ref = None`，重放零额外 I/O。
- 原始结果 **> 8 KiB**：写入内容寻址 blob，事件里存 `result_ref`，`result_inline = None`。
- 8 KiB 经 base64 膨胀后约 10.9 KiB，为 64 KiB 单条记录上限留出充足余量。`ActivityScheduled` 的大参数复用同一套 blob 机制。

### 3. 写入与 fsync 顺序（关键崩溃不变量）

1. Engine 计算 `digest = BLAKE3(payload)`。
2. 若超过内联阈值且目标 blob 不存在：写临时文件 `blobs/tmp/<ulid>` → `write_all` → fsync 文件 → rename 到目标路径 → fsync 父目录。
3. blob 落盘成功后，才 append 带 `result_ref` 的 `ActivityCompleted` 并 fsync Journal。
4. 若目标 blob 已存在（内容寻址天然去重），直接复用。

**禁止先写事件后写 blob。** 崩溃若发生在第 2 步与第 3 步之间，只留下无引用的孤儿 blob，不影响恢复。

### 4. 重放解析与孤儿清理

- Engine 在调用 `on_event` 前，若事件含 `result_ref`，先从 blob store 读取字节，校验 `size` 与 BLAKE3 摘要，再连同结果字节一起交给 Workflow。
- 已 ack 事件引用的 blob 缺失或校验失败，视为存储损坏：暂停该 run 并显式报错，不重新执行外部副作用。
- 孤儿 blob 不影响正确性；提供离线 GC：扫描 Journal 引用的 digest 集合，清理无引用且早于安全时间窗口的文件。

## 后果

- 变简单：Workflow 保持纯同步；已提交事件永不悬空；重复结果天然去重。
- 变复杂：引入 blob 目录布局、父目录 fsync 与离线 GC；`ActivityCompleted` 新增 `result_inline` 字段，同步修订 ADR-0006 §7 事件表（实现尚未发布，`schema_version` 保持 1）。
- 需要后续验证的假设：8 KiB 阈值对典型 Agent 工具输出的覆盖比例；macOS 上 blob 父目录 fsync 的开销。
- 如果重做会改什么：若 P1 实测 blob 文件数过多，可把 blob 后端替换为单文件 append-only pack，对 Engine 与 Workflow 接口不变。

## 参考

- `docs/CONTRACTS.md` §2、§8
- ADR-0006（事件信封与 `state_hash`）
- ADR-0007（64 KiB 单条记录上限）
- ADR-0010（持久性模型）
