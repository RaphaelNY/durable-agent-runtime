# ADR-0006：事件信封、身份与 schema_version

- 日期：2026-12-09
- 状态：接受

## 背景

journal 里同时存在三套身份，必须先分清，否则实现中必然互相借用：

| 身份 | 作用域 | 用途 | 谁生成 |
| --- | --- | --- | --- |
| `event_id` | 全局 | 外部引用、日志排查、去重辅助 | Engine 在 append 时生成一次 |
| `(run_id, seq)` | 单个 run | 重放顺序、状态机输入 | 单写者按 run 递增 |
| `JournalPosition` | 物理日志 | indexer checkpoint、恢复扫描 | Journal 写入时确定 |

`event_id` 不是重放顺序，`seq` 不是全局唯一，`JournalPosition` 不进事件。

## 决定

### 1. EventId 与 RunId = ULID

- `EventId = ULID`，`RunId = ULID`；两者共用 `ulid` crate。
- 否决 `hash(run_id, seq)`：身份与位置耦合，且与 `EpisodeId = hash(run_id, seq)` 公式撞名。“事件身份”和“派生记忆身份”必须分开。
- 否决 UUIDv7：与 ULID 同类，多 10 字符、多一个类型模式。
- `RunId` 在 run 创建时生成，写入 `RunStarted`，恢复时读取，不重新生成。
- `EventId` 在 append 时生成一次，写入 journal；重放只读它，**绝不重新生成**。如果崩溃后恢复发现事件已经存在，复用它；只有重新 append 的新事件才生成新 ULID。
- `EventId` 不是主要去重依据；`(run_id, seq)` 和 journal 位置才是。
- wire format：26 字符 Crockford base32 字符串；写入用大写，读取大小写不敏感。

### 2. seq

- `seq: u64`，每个 `run_id` 内从 0 开始，严格 +1。
- 只有单写者分配；全局 journal 的跨 run 顺序由文件位置表示，不用 `seq`。
- 恢复时扫描该 run 的事件，取最大 `seq`，下一个 = max + 1。
- **seq 以恢复后的有效前缀为准**。`append` 返回错误不代表记录一定没落盘：如果 fsync 失败但记录已经落盘，恢复会发现它，继续用它；只有确认记录不在有效前缀里，才复用 `seq`。
- `seq` 出现缺口 = 损坏；处理见 ADR-0007。

### 3. ts_ms

- `ts_ms: u64`，Unix epoch 毫秒。
- 来自注入的 `Clock`，存进事件；重放直接读，不重算。
- 只用于展示和定时器，**不参与排序**；排序只认 `seq`。
- Workflow 不能直接读墙钟；只能使用事件里的时间，或通过命令设置定时器。
- `Clock` trait 的具体形状由 ADR-0011 定稿；本 ADR 只要求它可注入、测试可控。

### 4. schema_version

- `schema_version: u16`，从 1 开始。
- **加带默认值的可选字段**：只有在该字段**不影响重放语义、状态机命令或 state_hash** 时，才可以不升版本；旧代码忽略未知字段（不要 `deny_unknown_fields`）。
- 删除字段、改语义、增加必填字段、新增事件类型、新增 `ErrorClass` 变体：必须升版本。
- 读到高于当前支持版本的 event → 明确报错，不猜、不跳过。
- 旧版本事件 → 通过纯迁移函数升级到当前内部表示；迁移函数要有测试夹具。
- `format_version`（journal 头）和 `schema_version`（事件）独立演进：改分帧不动事件 schema，反过来也一样。
- 影响 replay 语义的字段必须升版本。例：新增 `retry_hint` 并让新代码据此改变重试行为，旧代码忽略它就会重放出不同行为——这类字段不能留在同一版本。

### 5. error_class = 闭集合枚举

- 序列化为稳定小写字符串，首批：

  | 枚举 | wire 值 | 含义 |
  | --- | --- | --- |
  | `Timeout` | `"timeout"` | 超过 timeout |
  | `Transient` | `"transient"` | 可重试（网络、5xx、限流） |
  | `Permanent` | `"permanent"` | 不可重试（校验失败、4xx） |
  | `Cancelled` | `"cancelled"` | 取消 |
  | `Internal` | `"internal"` | 引擎/工作流 bug |
  | `Unknown` | `"unknown"` | 未分类，默认不自动重试 |

- journal 不存错误栈；详细错误留在日志/调试输出，不作为 replay 输入。
- 新增变体必须升 `schema_version`；wire 值一旦发布不能改名。
- 否决自由字符串：metrics 基数失控、重试策略无法穷举、拼写漂移。

### 6. StepId = u64

- `StepId = u64`，由 Workflow 状态机内的确定性计数器生成；计数器是 `State` 的一部分，随快照走。
- `idempotency_key` 的输入编码必须无歧义：

  ```text
  BLAKE3/SHA-256(run_id.to_bytes() || 0x00 || step_id.to_le_bytes())
  ```

  其中 `run_id.to_bytes()` 是 ULID 的 16 字节值，不是字符串；`0x00` 分隔符避免拼接歧义；输出小写十六进制。
- hash 算法与 `Digest` 保持一致，由 ADR-0008 定稿；一旦发布不能悄悄换算法。
- `idempotency_key = hash(run_id, step_id)` 依赖重放时 `step_id` 完全一致，所以不能用随机 UUID/时间戳。
- 可读性由 `name` 字段承担；`step_id` 只负责身份。

### 7. EventEnvelope 与 EventKind

```rust
struct EventEnvelope {
    event_id: EventId,      // ULID
    run_id: RunId,          // ULID
    seq: u64,               // per run, from 0
    ts_ms: u64,             // injected clock, Unix epoch ms
    schema_version: u16,    // 1
    kind: EventKind,        // internally tagged: {"type":"RunStarted", ...}
}
```

事件类型与字段（Digest/BlobRef 的表示见 ADR-0008）：

| 事件 | 字段 |
| --- | --- |
| `RunStarted` | `workflow: String`, `input_digest: Digest` |
| `ActivityScheduled` | `step_id: StepId`, `name: String`, `params_digest: Digest`, `idempotency_key: String`, `timeout_ms: u64`, `max_attempts: u32` |
| `ActivityCompleted` | `step_id: StepId`, `attempt: u32`, `result_digest: Digest`, `result_inline: Option<Vec<u8>>`, `result_ref: Option<BlobRef>` |
| `ActivityFailed` | `step_id: StepId`, `attempt: u32`, `error_class: ErrorClass`, `retry_at_ms: Option<u64>` |
| `TimerSet` | `timer_id: TimerId`, `fire_at_ms: u64` |
| `TimerFired` | `timer_id: TimerId` |
| `RunCompleted` | `result_digest: Digest` |
| `RunFailed` | `error_class: ErrorClass` |

- `EventKind` 用 internally-tagged 表示，tag 字段为 `type`；事件字段嵌在 `kind` 下，不和外层 envelope 字段混在一起。
- 新增事件类型必须升 `schema_version`；旧代码遇到未知 `type` 必须报错。
- 同一 `schema_version` 下新增可选字段时，旧代码忽略未知字段；未知类型和未知版本则报错。

wire format：

- `event_id` / `run_id`：26 字符 ULID 字符串。
- `seq` / `ts_ms` / `step_id` / `timer_id` / `attempt` / `timeout_ms` / `max_attempts`：JSON number。
- `schema_version`：JSON number。
- `kind`：嵌套对象 `{"type": "...", ...}`。
- `error_class`：小写稳定字符串（见第 5 节）。
- `Digest`：BLAKE3-256 的 64 字符小写十六进制字符串；`BlobRef` 为 `{ digest, size }`；`result_inline` 用 base64 编码（阈值与写入顺序见 ADR-0008）。

### 8. state_hash 与状态推进

- **状态推进只发生在事件成功落盘之后**：run 内存状态只能来自已落盘事件的重放；append 失败时不能对外暴露新状态。
- `state_hash` 只覆盖 `Workflow::State`，不覆盖 envelope 本身。
- 排除 `event_id`、`ts_ms` 这类 run-specific 非确定性字段；`State` 里实际存储的确定性字段（例如 `last_seq`、StepId 计数器）都要纳入。
- 用 canonical 编码（有序 map/字段，避免 HashMap 迭代顺序）再计算 hash；hash 算法与 `Digest` 一致，见 ADR-0008。
- 如果 State 的字段/编码改变，state_hash 会变；跨代码版本比较哈希时要有版本意识。

## 附加显式规则

- **写入原子性**：append = 序列化 + CRC + 拼整行 buffer（换行最后）+ `write_all` + fsync；不要求一次系统调用，崩溃只会留下没有换行的前缀（见 ADR-0007 §3）。
- **未知字段 vs 未知类型**：同一版本新增可选字段 → 旧代码忽略；未知事件类型/未知版本 → 报错。两者方向相反，测试要分开造。
- **seq 缺口 = 损坏**；处理见 ADR-0007。
- **EventId 不参与排序**；排序只认 `seq`，物理位置只认 `JournalPosition`。

## 后果

- 变简单：身份语义单一，review 时有明确判据判断“这个 ID 该用哪个”。
- 变复杂：`Clock` trait 与 ULID 依赖进入 schema crate；迁移函数需要长期维护。
- ULID 的墙钟回拨不影响排序（排序只用 `seq`），但影响 `event_id` 的时间有序性——可接受。
- `idempotency_key` 的字节编码和 hash 算法必须固定；换算法等于换 ID，不能悄悄做。
- 关联：分帧见 ADR-0007；Digest 算法与 payload 存储见 ADR-0008；checkpoint、水位线与状态快照版本见 ADR-0009；Clock 形状见 ADR-0011。

## 参考

- `docs/CONTRACTS.md` §1、§2
- `docs/decisions/0007-journal-framing.md`
- `docs/decisions/0010-durability-model.md`
- GitHub issue #1
