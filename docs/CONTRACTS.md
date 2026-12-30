# 契约（P0 首先要定的东西）

这份文档是设计工作纸，不是最终规范。**在开始写 engine 之前，把这里的开放问题逐个回答并记成 ADR**，否则事件 schema 会在实现中反复返工。

## 1. 事件信封

```rust
struct EventEnvelope {
    event_id: EventId,      // ULID，append 时生成一次
    run_id: RunId,          // ULID
    seq: u64,               // 每个 run 内单调递增，从 0 开始
    ts_ms: u64,             // 注入 Clock，Unix epoch ms；只用于展示/定时器
    schema_version: u16,    // 当前为 2；v1 事件读取时升级，规则见 ADR-0006 / ADR-0012
    kind: EventKind,
}
```

`seq` 是重放顺序的唯一依据；`ts_ms` 只用于展示和定时器，不参与排序。

> 已定稿：见 [ADR-0006](decisions/0006-event-envelope.md)。EventId/RunId = ULID；seq 规则、ts_ms 注入时钟、schema_version 升级规则和 wire format 都在 ADR-0006。

## 2. 事件类型（草案）

```rust
enum EventKind {
    RunStarted {
        workflow: String,
        input_digest: Digest,
        input_inline: Option<Vec<u8>>, // ≤8 KiB 内联，与 input_ref 必有其一（v2）
        input_ref: Option<BlobRef>,    // >8 KiB 走内容寻址 blob
    },
    ActivityScheduled {
        step_id: StepId,
        name: String,
        params_digest: Digest,
        idempotency_key: String,
        timeout_ms: u64,
        max_attempts: u32,
    },
    ActivityCompleted {
        step_id: StepId,
        attempt: u32,
        result_digest: Digest,
        result_inline: Option<Vec<u8>>, // 小结果内联，阈值见 ADR-0008
        result_ref: Option<BlobRef>,    // 大结果走内容寻址 blob
    },
    ActivityFailed {
        step_id: StepId,
        attempt: u32,
        error_class: String,     // 稳定的分类，不是错误字符串
        retry_at_ms: Option<u64>,
    },
    TimerSet {
        timer_id: TimerId,
        fire_at_ms: u64,
    },
    TimerFired {
        timer_id: TimerId,
    },
    SignalReceived {
        name: String,
        payload_digest: Digest,
        payload_inline: Option<Vec<u8>>, // ≤8 KiB 内联
        payload_ref: Option<BlobRef>,    // >8 KiB 走内容寻址 blob
    },
    CancelRequested, // 交给状态机决定后续命令，不直接终止 run
    RunCompleted {
        result_digest: Digest,
    },
    RunFailed {
        error_class: String,
    },
}
```

约定：

- 小结果（`result_inline`）直接内联进事件，保证重放零额外 I/O；大结果先写内容寻址 blob 并 fsync，成功后才 append 带 `result_ref` 的事件。
- 重放时 `on_event` 保持纯同步：由 Engine 在读日志侧解析 `result_ref`、按 `result_digest` 校验内容后交给 Workflow，Workflow 不直接访问 blob store。
- 先写事件后写 blob 会在崩溃后留下悬空引用，禁止该顺序；先写 blob 崩溃只会留下可清理的孤儿 blob。
- `error_class` 是稳定枚举/短字符串，便于统计和重试策略；不要存完整错误栈。
- 新增字段必须向后兼容；删除/改语义必须升 `schema_version`。

> 事件字段与 wire format 见 ADR-0006；Digest/BlobRef 的表示、`result_inline` 8 KiB 阈值与 blob 写入顺序已定稿，见 [ADR-0008](decisions/0008-payload-and-blob.md)。v2 新增输入字段、`SignalReceived`、`CancelRequested` 与 Execution API 契约见 [ADR-0012](decisions/0012-execution-api.md)。

## 3. Journal 记录分帧

候选方案：

| 方案 | 优点 | 缺点 |
| --- | --- | --- |
| JSONL + 行外 CRC32C | 可直接 `tail -f`，调试友好；CRC 不必 canonical JSON | 行格式约束；比二进制慢 |
| 二进制帧 `[len][crc32c][payload]` | 截断/撕裂检测直接，性能好 | 不可读，需要工具 |
| 长度前缀 + JSON + CRC | 兼顾 | 实现稍多 |

**已定稿：JSONL + 行外 CRC32C 前缀，见 [ADR-0007](decisions/0007-journal-framing.md)。**

- 格式：`<8 位十六进制 CRC32C> <compact JSON>\n`；CRC 覆盖空格后的 JSON 字节，不含前缀和换行。
- 文件头：首行 header 记录，含 magic 和 `format_version`。
- 读取时顺序扫描到第一条无效记录；尾部损坏截断 + fsync，中间损坏默认报错（不跳过）。
- 不允许空行；单条记录上限 64 KiB，超过走 blob。
- 位置用 `JournalPosition { segment_id, offset }`；MVP 只有 segment 0。

## 4. 状态机契约

```rust
trait Workflow {
    type State: Snapshot;

    /// 重放时按 seq 顺序调用；返回该事件之后应发出的命令。
    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError>;

    fn state_hash(&self) -> Digest;
}

enum Command {
    ScheduleActivity { step_id: StepId, name: String, params: Vec<u8>, timeout_ms: u64, max_attempts: u32 },
    SetTimer { timer_id: TimerId, fire_at_ms: u64 },
    CompleteRun { result: Vec<u8> },
    FailRun { error_class: String },
}
```

确定性规则（写进 review checklist）：

- 工作流代码里不允许读时钟、随机数、环境变量、文件、网络。
- 定时器只能通过 `SetTimer` 命令和 `TimerFired` 事件推进。
- 活动结果只能来自 `ActivityCompleted` 事件，不能直接调用外部系统。
- 重放时，`on_event` 返回的命令序列必须与历史记录一致；不一致就是非确定性，必须报错而不是继续。
- **重放错误分类**：重放期的命令不匹配返回 `ReplayError::NonDeterministic`（携带 `seq`、期望命令与实际命令），Engine 暂停该 run 并保留原日志，**不追加 `RunFailed`**，以便回滚代码后继续恢复。业务失败只能由 Workflow 显式返回 `Command::FailRun`，才落盘 `RunFailed`。
- **单写者事件循环**：每个 run 的外部输入（Activity 完成、定时器、取消/审批信号）汇入同一队列，统一分配 `seq`、append、调用 `on_event`；Worker 只回传消息，不直接修改 `Workflow::State`。
- **单步命令批处理与 GroupCommit**：`Durability::GroupCommit` 下同批输入的输入事件与各自 `on_event` 产出的命令事件按 `[输入1, 命令..., 输入2, 命令...]` 顺序合并为一批，只 `write_all` + fsync 一次；重放时按顺序做命令前缀匹配，已落盘的跳过、未落盘的补写。任何 Activity 在其 `ActivityScheduled` 所在批次 fsync 成功前不得派发。批次 fsync 失败时整批不部分 ack，并终止循环交由重启重放（见 ADR-0010 §4）。

## 5. Activity 契约

```rust
enum Idempotency {
    ReadOnly,             // 无副作用，可任意自动重试
    KeyedWrite,           // 支持幂等键，携带同一 idempotency_key 自动重试
    NonIdempotentWrite,   // 不支持幂等键的写操作（如任意 Shell、无去重发信）
}

trait Activity {
    type Input: DeserializeOwned;
    type Output: Serialize;

    fn idempotency(&self) -> Idempotency;

    fn execute(
        &self,
        ctx: &ActivityContext,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, ActivityError>> + Send;
}
```

实现约定：

- `ActivityScheduled` 与 `ActivityCompleted` 对称携带 `params_inline` / `params_ref`（≤8 KiB 内联，超过先写 blob 再写事件），保证崩溃恢复时能取回完整参数。
- `ActivityError` 区分 `NotSent`（请求未离开本进程，任何幂等等级均可重试）、`UnknownOutcome`（超时/断连，非幂等写挂起）与 `Permanent`（不重试）。
- 挂起通过 `EngineCommand::ActivitySuspended` 通知上层，不写终止 `ActivityFailed`，保持 `ActivityScheduled` 悬挂等待人工裁决。

语义：

- **至少一次**：崩溃恢复后，未记录完成的活动会被重新调度，可能执行两次。
- **幂等键**：`idempotency_key = hash(run_id, step_id)`，重试复用同一个键；外部系统用它去重。
- **超时与结果未知**：超时或连接中断时，请求可能已在服务端提交（与 CP5 同属结果未知窗口）。`ReadOnly` 与 `KeyedWrite` 自动重试；`NonIdempotentWrite` 仅在请求确定未发出时自动重试，结果未知时暂停并等待重试策略或人工裁决。
- **取消**：尽力而为；不保证副作用已停止。取消以非终止的 `CancelRequested` 事件进入状态机，由状态机决定清理与终止命令；取消后 Worker 若仍返回完成结果，Engine 记录事实事件，状态机按当前 run 状态决定是否采纳。
- **结果**：完成后写 `ActivityCompleted`，小结果内联、大结果存 digest + blob ref（先落盘 blob）；重放时直接复用，不再执行。
- **三阶段意图日志（后续可选，P1 不实现）**：增加 `ActivityStarted { step_id, attempt }`（fsync 后再发起调用），可把“已调度未派发”与“已派发结果未知”区分开，让非幂等写工具在派发前崩溃时也能自动重试。每次调用多一次 fsync，且仅覆盖派发前窗口，收益偏窄；待出现远程 worker、长排队派发或非幂等工具占比较高等场景再评估（新增事件类型需升 `schema_version`）。

不要承诺"exactly-once 副作用"。正确表述是：**至多一次重放复用 + 至少一次执行 + 幂等键**。

## 6. 索引契约

```rust
struct Episode {
    episode_id: EpisodeId,   // 稳定 ID：hash(run_id, seq) 或 hash(内容)
    run_id: RunId,
    event_id: EventId,
    ts_ms: u64,
    text: String,
    metadata: BTreeMap<String, String>,
}

trait VectorIndex {
    fn upsert(&mut self, episode: &Episode, vector: &[f32]) -> Result<()>;
    fn search(&self, query: &[f32], k: usize, filter: &Filter) -> Result<Vec<Hit>>;
    fn snapshot(&self) -> Result<IndexSnapshot>;
    fn restore(&mut self, snapshot: IndexSnapshot) -> Result<()>;
}

struct Checkpoint {
    last_position: JournalPosition,  // { segment_id, offset }；MVP 只有 segment 0
    snapshot_id: u64,
    schema_version: u16,
    checksum: Digest,
}
```

> 位置用 `JournalPosition { segment_id, offset }`，不存裸 offset；checkpoint 原子写、watermark 下界语义与状态快照版本已定稿，见 [ADR-0009](decisions/0009-checkpoint-and-watermark.md)。

索引规则：

- **幂等 upsert**：同一个 `episode_id` 重复写入不产生重复条目；内容变化则覆盖。
- **checkpoint 原子写**：临时文件 → fsync → rename；包含 `JournalPosition`、snapshot id、校验和。
- **watermark**：查询返回已消费到的位置，调用方据此判断新鲜度。
- **可重建**：删除索引目录后，从 journal（或 episode store）重新消费即可。
- **不阻塞写**：indexer 落后只影响查询新鲜度，不影响 engine。

## 7. 恢复语义（必须逐条测试）

| 场景 | 期望 |
| --- | --- |
| journal 尾部半条 | 截断到上一条完整记录；该步骤未完成 |
| 写 journal 前崩溃 | 事件不存在；run 从上一状态继续 |
| 写 journal 后、活动执行前崩溃 | 重放后重新调度活动 |
| 活动执行后、写完成事件前崩溃 | 重新调度；靠幂等键防止重复副作用 |
| 写完成事件后、fsync 前崩溃 | 视为未完成；同上 |
| 索引 upsert 后、checkpoint 前崩溃 | 从旧 checkpoint 重放；幂等 upsert |
| 索引快照损坏 | 从上一个有效快照 / journal 重建 |
| journal 已截断、索引 offset 过期 | 依赖稳定 episode id + episode store（见问题 3） |

## 8. 必须回答的开放问题

| # | 问题 | 建议默认 | 影响 |
| --- | --- | --- | --- |
| 1 | 参数/结果是内联还是 blob？ | 已定稿（ADR-0008）：≤8 KiB 内联，大结果走内容寻址 blob（先 fsync blob 再写事件，重放由 Engine 校验解析） | journal 大小、恢复速度 |
| 2 | 分帧用 JSONL+CRC 还是二进制？ | MVP 用 JSONL+CRC；保留切换二进制的接口 | 调试性、性能 |
| 3 | 日志是否截断？索引 offset 怎么对齐？ | MVP 不截断；索引存稳定 episode id + episode store，后续再加保留策略 | 最容易埋雷 |
| 4 | episode 的稳定 ID 是什么？ | `hash(run_id, seq)`；同一事件重复投影得到同一 ID | 幂等、去重 |
| 5 | embedding 从哪来？ | 测试用确定性 hash embedding（64 维）；生产可替换 provider | 可测性、外部依赖 |
| 6 | 查询一致性？ | 已定稿（ADR-0009）：最终一致 + watermark（已持久化消费进度的下界）；提供 `wait_for_watermark` | 读己之写 |
| 7 | 删除怎么处理？ | HNSW tombstone + 周期性重建 | 召回率、内存 |
| 8 | 快照如何原子？ | 已定稿（ADR-0009）：临时文件 + fsync + rename + 父目录 fsync + 校验和；run 快照带 `workflow_version` / `state_schema_version` | 崩溃恢复 |
| 9 | 并发模型？ | journal 单写者；每个 run 单写者事件循环；indexer 单写者；查询多读者（快照/RwLock） | 锁粒度 |
| 10 | 时间怎么注入？ | `Clock` trait；测试用可控时钟 | 可复现性 |
| 11 | schema 升级策略？ | 只加字段；语义变更升版本并写迁移函数 | 重放兼容 |
| 12 | 故障注入怎么做？ | 子进程 + 在写入边界 `kill -9`；测试钩子在 fsync 前后 | 验证强度 |

## 9. 契约定稿的完成标准

- [ ] 上面 12 个问题都有答案，并各自记录成 ADR（或合并成少数几篇）
- [ ] 能画出一次正常运行的完整事件序列
- [ ] 能画出 8 个崩溃点分别发生什么
- [ ] 能说明"至少一次 + 幂等键"与"exactly-once"的区别
- [ ] 能说明索引落后时查询返回什么
- [ ] 能说明日志截断后索引如何重建

在这之前不写 engine 代码。
