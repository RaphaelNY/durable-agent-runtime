# 崩溃矩阵：订酒店 run

> 状态：草稿（P0 / issue #7）
> 目标：在写 engine 之前，把一次 run 的每个崩溃点重启后的行为说清楚。
> 这份文档只描述行为，不写实现。

## 1. 场景

Agent 帮用户订酒店：

1. 调模型，决定订哪家（`llm.decide`）
2. 调酒店 API 下单（`hotel.book`）
3. 完成 run

输入：城市、日期、预算。这里只关心事件和崩溃边界，不关心具体酒店。

## 2. 组件与约定

| 组件 | 职责 |
| --- | --- |
| Workflow | 确定性状态机，只发命令，不直接做 I/O |
| Engine | 执行命令、调度 activity、追加事件 |
| Journal | 追加写的事件日志，唯一事实来源 |
| Activity | 外部调用（LLM、酒店 API），可能重复执行 |
| Indexer | 异步消费 journal，投影 episode |
| HNSW / Checkpoint | 派生索引与消费进度 |

约定：

- `idempotency_key = hash(run_id, step_id)`，重试复用，不包含 `attempt`。
- 事件里的 `seq` 是重放顺序的唯一依据。
- 已完成 activity 的结果从 journal 复用，重放不再次调用外部系统。
- `ActivityScheduled` 必须在调用对应 activity 之前 append 并按 ADR-0010 的持久性策略落盘；否则会出现矩阵未覆盖的“副作用已发生、调度事件未持久化”边界。
- 本文假设进入每个崩溃点时，之前的事件都已按持久性策略落盘；否则问题会退化为更早的崩溃点。
- 记录分帧见 ADR-0007：`<8 位 CRC32C> <compact JSON>\n`；恢复顺序扫描到第一条无效记录；尾部截断，中间损坏报错。
- 索引是派生视图：可以落后、可以重建，不阻塞写路径。
- 持久性承诺见 ADR-0010：已 ack 的事件掉电安全，未 ack 的事件可能丢失；本文的 CP3/CP6 按此定义。

## 3. 正常事件序列

### 3.1 事件表

| seq | 事件 | 写入者 | 触发条件 | 关键字段 |
| --- | --- | --- | --- | --- |
| 0 | `RunStarted` | Engine | run 创建，输入已落定 | `workflow=book_hotel`, `input_digest` |
| 1 | `ActivityScheduled(s1)` | Engine | Workflow 发出 `ScheduleActivity(llm.decide)` | `step_id=s1`, `idempotency_key`, `timeout_ms`, `max_attempts` |
| 2 | `ActivityCompleted(s1)` | Engine | LLM 返回决策 | `step_id=s1`, `attempt=1`, `result_digest`, `result_ref` |
| 3 | `ActivityScheduled(s2)` | Engine | Workflow 发出 `ScheduleActivity(hotel.book)` | `step_id=s2`, `idempotency_key`, `timeout_ms`, `max_attempts` |
| 4 | `ActivityCompleted(s2)` | Engine | 酒店返回 `booking_id` | `step_id=s2`, `attempt=1`, `result_digest`, `result_ref` |
| 5 | `RunCompleted` | Engine | Workflow 发出 `CompleteRun` | `result_digest` |

注意：Workflow 只产生命令；事件由 Engine 在执行边界写入。

### 3.2 引擎时序图

```mermaid
sequenceDiagram
    autonumber
    participant W as Workflow
    participant E as Engine
    participant J as Journal
    participant L as LLM API
    participant H as Hotel API

    E->>J: append(RunStarted)
    J-->>E: fsync ok
    E->>W: deliver RunStarted

    W->>E: ScheduleActivity(s1 llm.decide)
    E->>J: append(ActivityScheduled s1)
    J-->>E: fsync ok
    E->>L: call llm.decide
    L-->>E: decision
    E->>J: append(ActivityCompleted s1)
    J-->>E: fsync ok
    E->>W: deliver completed s1

    W->>E: ScheduleActivity(s2 hotel.book)
    Note over E,J: CP1 之前 / CP2 写入中 / CP3 fsync 前
    E->>J: append(ActivityScheduled s2)
    J-->>E: fsync ok
    Note over E,H: CP4 fsync 后、调用前
    E->>H: book(idempotency_key)
    H-->>E: booking_id
    Note over E,J: CP5 副作用后、完成事件前
    E->>J: append(ActivityCompleted s2)
    Note over E,J: CP6 写入后、fsync 前
    J-->>E: fsync ok
    E->>W: deliver completed s2

    W->>E: CompleteRun
    E->>J: append(RunCompleted)
    J-->>E: fsync ok
```

### 3.3 索引时序图

```mermaid
sequenceDiagram
    autonumber
    participant I as Indexer
    participant J as Journal
    participant X as HNSW
    participant C as Checkpoint

    I->>J: tail from last checkpoint
    J-->>I: events
    I->>X: upsert(episode_id, vector)
    Note over X,C: CP7 upsert 后、checkpoint 前
    I->>C: write checkpoint
    I->>X: snapshot()
    Note over X: CP8 快照写入中
```

## 4. 八个崩溃点总览

| ID | 崩溃边界 | 崩溃瞬间磁盘/外部状态 | 恢复后状态 | 重复副作用 | 测试方法 |
| --- | --- | --- | --- | --- | --- |
| CP1 | `ActivityScheduled(s2)` append 之前 | journal 尾部是 seq 2；没有 s2 的调度事件 | 重放到 seq 2；Workflow 重新发出命令；写 seq 3 后调用酒店 API | 否；崩溃前未调用，恢复后只调用一次 | append 调用前 `kill -9` |
| CP2 | append 写入过程中 | journal 尾部是半条 `ActivityScheduled(s2)`；CRC 不匹配 | 截断到 seq 2 末尾；重放后重新写 seq 3 | 否；酒店 API 未调用，恢复后只调用一次 | 写一半后 `kill -9` |
| CP3 | append 写入后、fsync 之前 | 记录可能只在页缓存；是否落盘取决于持久性模型 | 完整→按 seq 3 继续；缺失→同 CP1；半条→同 CP2 | 否；酒店 API 未调用，恢复后只调用一次 | fsync 前 `kill -9`，分别模拟完整/缺失/半条 |
| CP4 | fsync 成功、`hotel.book` 调用之前 | 调度事件已持久化；酒店 API 未调用 | 重放到 seq 3；s2 已调度未完成；重新调度 activity | 否；崩溃前未调用，恢复后只调用一次 | activity 调用前 `kill -9` |
| CP5 | `hotel.book` 返回成功、`ActivityCompleted(s2)` 之前 | 酒店已下单；journal 没有完成事件，也没有 `booking_id` | 重放到 seq 3；s2 pending；用同一幂等键重新调用 | 可能；调用 2 次，靠幂等键收敛为 1 次下单（外部支持时） | activity 返回后 `kill -9` |
| CP6 | `ActivityCompleted(s2)` 写入后、fsync 之前 | 完成事件可能未持久化；酒店已下单 | 完整→复用结果；缺失/半条→按 pending 重试 | 可能；缺失/半条时调用 2 次，靠幂等键收敛 | completion 写后 `kill -9` |
| CP7 | indexer upsert 后、checkpoint 之前 | 索引已包含 episode；checkpoint 仍是旧位置 | 从旧 checkpoint 重放；重复投影并幂等 upsert | 否；稳定 `episode_id` + 幂等 upsert 去重 | checkpoint 写前 `kill -9` |
| CP8 | 索引快照写入过程中 | 快照文件半写，可能缺少尾部/校验和 | 丢弃无效快照；回退到上一有效快照 + journal 重放；无则从 0 重建 | 否；重建仍按 `episode_id` 幂等 upsert | 快照写一半后 `kill -9` |

“重复副作用”一列只填“是/否/可能”，并在逐点分析里说明靠什么收敛（幂等键、结果复用、重建等）。

## 5. 逐点分析

每个点都回答同样五个问题：

1. 重启后 journal 能读到哪一条事件？
2. run 状态是什么（哪个 step pending / completed）？
3. 下一步动作是什么（重放、重调度、复用结果）？
4. 会不会重复副作用？靠什么收敛？
5. 对应哪条不变量？怎么测试？

### CP1：`ActivityScheduled(s2)` append 之前

#### CP1 崩溃瞬间

- Workflow 已经发出 `ScheduleActivity(hotel.book)` 命令。
- Engine 还没把 `ActivityScheduled(s2)` 写进 journal。
- 酒店 API 没有被调用。

#### CP1 结论

- 重放位置：从 seq 0 重放到 seq 2（`ActivityCompleted(s1)`）；s2 没有任何记录，也没有半条记录可截断。若实现快照，则从快照 + 后续事件重放。
- run 状态：s1 completed；s2 尚未调度。Workflow 内存里的 `ScheduleActivity(hotel.book)` 命令没有持久化。
- 下一步：Workflow 在重放中根据状态重新发出 `ScheduleActivity(s2)`；Engine append `ActivityScheduled(s2)`（seq 3），按持久性策略落盘后再调用 `hotel.book`。
- 重复副作用：否。崩溃前酒店 API 没有被调用；恢复后正常调用一次。幂等键仍然要带，但 CP1 不依赖它去重。
- 不变量：journal 是唯一事实来源（未落盘的命令不算数）；重放确定性（同一事件序列重新生成同一命令）。
- 测试方法：在 Workflow 发出命令后、`journal.append` 前 `kill -9`；重启后断言最后事件是 seq 2、随后写入 seq 3、酒店 mock 调用次数 = 1。

### CP2：append 写入过程中

#### CP2 崩溃瞬间

- journal 尾部出现半条 `ActivityScheduled(s2)` 记录。
- 这条记录可能缺少结尾换行、CRC 或 JSON 尾部。
- 酒店 API 没有被调用。

#### CP2 结论

- 重放位置：CRC/解析失败的那条记录不算有效事件；截断到 seq 2（`ActivityCompleted(s1)`）的末尾，再从 seq 0 重放到 seq 2（有快照则从快照 + 后续事件）。
- run 状态：s1 completed；s2 未调度。半条记录不占用 `seq`，下一次 append 仍写 seq 3。
- 下一步：Engine 把文件截断到最后一条完整记录的末尾，并 fsync 截断结果；Workflow 重放后重新发出 `ScheduleActivity(s2)`；Engine 以 seq 3 重新 append `ActivityScheduled(s2)`，落盘后再调用 `hotel.book`。
- 重复副作用：否。崩溃发生在 append 阶段，酒店 API 从未被调用；恢复后只调用一次。
- 不变量：journal 尾部半条记录可被检测并截断到最后一条完整记录；journal 是唯一事实来源；重放确定性。
- 测试方法：在 append 写入一半后 `kill -9`（测试钩子控制写入字节数）；重启后断言：CRC/解析失败被识别、文件截断到 seq 2 末尾、seq 3 重新写入、酒店 mock 调用次数 = 1、seq 0–2 的字节不变。
- 截断本身再崩：截断是幂等的。只要只向“最后一条已验证记录的末尾”收缩，重启后会再次检测并截断，不会伤到更早的记录。
- 边界：只处理尾部损坏。如果 CRC 失败发生在文件中间（后面还有有效记录），不能截断，必须报错停止——否则会丢掉后面的有效事件。

### CP3：append 写入后、fsync 之前

#### CP3 崩溃瞬间

- `ActivityScheduled(s2)` 已经写入，但尚未 fsync。
- 进程崩溃时页缓存通常还在；掉电时可能丢失。ADR-0010：CP3 尚未 ack，三种磁盘状态都可能出现。
- 酒店 API 没有被调用。

#### CP3 结论

- 重放位置：取决于磁盘上的实际状态，三种都必须处理：
  - 记录完整存在：重放到 seq 3（`ActivityScheduled(s2)`）；Workflow 重放出的命令与历史一致；Engine 识别 s2 已调度、未完成，重新调度 activity。
  - 记录完全缺失：同 CP1；重放到 seq 2，Workflow 重新发出命令，Engine 重新写 seq 3。
  - 记录半条：同 CP2；CRC/解析失败，截断到 seq 2 末尾，重放后重写 seq 3。
- run 状态：s1 completed；s2 可能已调度（记录在）或未调度（记录缺失/损坏）；酒店 API 未调用。
- 下一步：三种情况收敛到同一状态：seq 3 存在且 s2 未完成 → Engine 调度 `hotel.book`。恢复后酒店 API 只调用一次。
- 重复副作用：否。CP3 在 activity 调用之前，酒店 API 从未被调用；这里不依赖幂等键去重（但键仍要带）。
- 不变量：journal 是唯一事实来源；重放确定性；尾部损坏可截断；恢复对“记录完整/缺失/半条”三种状态都必须安全。
- 测试方法：在 write 返回后、fsync 前 `kill -9`（测试钩子）；分别构造三种磁盘状态（完整、缺失、半条），断言最终状态一致、seq 3 只出现一次、酒店 mock 调用次数 = 1。
- 关键前提：Engine 在调用 activity 前必须完成调度事件的持久化（见 §2 约定）；否则 CP3 会和 CP5 重叠，矩阵需要增加“副作用已发生、调度事件未持久化”的点。
- ADR-0010：`kill -9` 时页缓存仍在，记录通常完整；掉电时可能缺失或撕裂。已 ack 的事件掉电安全；CP3 尚未 ack，所以测试必须覆盖完整/缺失/半条三种状态。

### CP4：fsync 成功、`hotel.book` 调用之前

#### CP4 崩溃瞬间

- `ActivityScheduled(s2)` 已持久化。
- Engine 还没调用酒店 API。

#### CP4 结论

- 重放位置：重放到 seq 3（`ActivityScheduled(s2)`）；这是最后一条完整且已持久化的事件。
- run 状态：s1 completed；s2 **pending**（已调度、未完成）。没有 `ActivityCompleted(s2)`。
- 下一步：Workflow 重放出的命令与历史一致；Engine 识别 s2 已调度但未完成，重新调度 `hotel.book`。酒店 API 在恢复后调用一次。
- 重复副作用：否。崩溃前酒店 API 未被调用；恢复后只调用一次。幂等键仍要带，但 CP4 不依赖它去重。
- 不变量：已完成 activity 的结果从 journal 复用（s1 不重新执行）；未完成 activity 会重新调度；journal 是唯一事实来源；重放确定性。
- 测试方法：在 fsync 返回后、调用 activity 前 `kill -9`；重启后断言最后事件是 seq 3、s2 pending、酒店 mock 调用次数 = 1、s1 没有被重新执行。
- 为什么比 CP3 简单：fsync 成功意味着 seq 3 完整且持久，恢复时只有一种确定状态，不需要处理“记录缺失/半条”的分支。CP4 本身没有分支，但通用恢复逻辑仍要覆盖 CP1–CP3 的情况。

### CP5：`hotel.book` 返回成功、`ActivityCompleted(s2)` 之前

#### CP5 崩溃瞬间

- 酒店 API 已经返回 `booking_id`，副作用已经发生。
- journal 里只有 `ActivityScheduled(s2)`，没有完成事件。

#### CP5 结论

- 重放位置：重放到 seq 3（`ActivityScheduled(s2)`）；journal 中没有 `ActivityCompleted(s2)`，也没有 `booking_id`。
- run 状态：s1 completed；s2 pending（已调度、未完成）。酒店侧副作用已经发生，但 journal 不知道结果。
- 下一步：Engine 用 `ActivityScheduled(s2)` 里的同一个 `idempotency_key` 重新调用 `hotel.book`；成功后写 seq 4 `ActivityCompleted(s2)`。
- 重复副作用：**可能**。酒店 API 可能被调用 2 次（崩溃前 1 次，恢复后 1 次）。如果酒店按幂等键去重，只会产生 1 次下单效果；如果不支持幂等，无法阻止 2 次下单。
- 不变量：至少一次执行 + 幂等键；不承诺 exactly-once 副作用。`booking_id` 不在 journal 里，不能靠它去重；可靠的是持久化在 seq 3 里的幂等键。
- 测试方法：在 activity 返回后、`ActivityCompleted(s2)` 写入前 `kill -9`；用 mock 酒店记录调用次数和幂等键；断言：调用 2 次、幂等键相同、去重后下单 1 次；再用不支持幂等的 mock 验证重复下单会发生（承认限制）。
- 关键点：幂等键必须在调度时确定并持久化（`hash(run_id, step_id)`），不能包含 `attempt`，也不能在恢复时重新随机生成。
- 边界：如果外部系统不支持幂等键，系统只能承诺 at-least-once 执行；重复副作用需要人工对账或由外部系统自己解决。

### CP6：`ActivityCompleted(s2)` 写入后、fsync 之前

#### CP6 崩溃瞬间

- 完成事件已经写入，但尚未 fsync。
- 酒店已经下单；完成事件可能持久化，也可能丢失。

#### CP6 结论

- 重放位置：取决于 seq 4 的磁盘状态：
  - 完整存在：重放到 seq 4（`ActivityCompleted(s2)`）；s2 completed，结果从 journal 复用，不再调用酒店。
  - 完全缺失：重放到 seq 3；s2 pending；用同一幂等键重新调用 `hotel.book`，成功后重写 seq 4。
  - 半条：CRC/解析失败，截断到 seq 3 末尾；之后同“缺失”。
- run 状态：s1 completed；s2 可能 completed（seq 4 在）或 pending（seq 4 缺失/损坏）；酒店侧副作用已经发生。
- 下一步：完整 → 复用 `booking_id`，继续到 `RunCompleted`；缺失/半条 → 重新调度 `hotel.book`，写新的 seq 4。
- 重复副作用：**可能**。缺失/半条时酒店 API 调用 2 次；幂等键相同，外部支持时收敛为 1 次下单。完整时不再调用。
- 不变量：已完成 activity 的结果从 journal 复用；未完成或结果未持久化的 activity 会重新调度；journal 是唯一事实来源；尾部损坏可截断；有效事件必须是连续前缀。
- 测试方法：在 `ActivityCompleted(s2)` 写入后、fsync 前 `kill -9`；分别构造 seq 4 完整/缺失/半条三种状态；断言：完整时酒店调用次数仍为 1、缺失/半条时为 2 且幂等键相同、最终只有一次下单效果。
- 与 CP3 的区别：CP3 崩溃时 activity 还没调用，缺失/半条不会产生重复副作用；CP6 已经调用，缺失/半条会重试，必须靠幂等键。
- 与 CP5 的关系：CP5 是 seq 4 完全没写；CP6 的“缺失/半条”分支退化为 CP5，“完整”分支则是结果复用。
- 更深一层：恢复只接受连续前缀。如果 seq 4 丢失但 seq 5 存在，不能跳过 seq 4 继续；应截断到 seq 3，seq 5 视为无效。否则 run 状态会带着缺口前进。

### CP7：indexer upsert 后、checkpoint 之前

#### CP7 崩溃瞬间

- 索引已经包含这条 episode（或已经更新）。
- checkpoint 仍指向旧位置。
- Engine 的 run 状态不受影响。

#### CP7 结论

- 重放位置：indexer 从 checkpoint 指向的旧 offset 开始重新消费；这条事件会被再次投影。
- 索引状态：episode 已经 upsert 到 HNSW；checkpoint 仍指向旧 offset。索引暂时领先于 checkpoint，watermark 仍是旧位置。
- 下一步：重新投影同一事件，得到同一个 `episode_id = hash(run_id, seq)` 和同一个确定性 embedding；再次 `upsert`，覆盖同一条目；确认 upsert 持久化后，再写新 checkpoint。
- 重复 episode：否，前提是 `episode_id` 稳定且 `upsert` 幂等。如果 upsert 只是追加节点、不按 ID 去重，就会产生重复条目，重复数 > 0。
- 不变量：索引是派生视图；至少一次消费 + 幂等 upsert；checkpoint 只能落后于索引，不能领先于索引；watermark 是已确认消费位置。
- 测试方法：在 upsert 返回后、checkpoint 写入前 `kill -9`；重启后断言：事件被再次消费、`episode_id` 相同、索引条目数不增加、checkpoint 最终推进、watermark 最终追上。
- 顺序约束：必须先让 upsert 持久化，再推进 checkpoint。反过来（checkpoint 先写、upsert 未持久化）会丢 episode；重启后 checkpoint 说已消费，但索引里没有。
- 前提：索引要么持久化，要么能从快照/journal 重建；checkpoint 只能记录已经持久化的索引进度。
- 确定性要求：projector 对同一事件必须产出同样的 episode 内容，embedder 对同样内容必须产出同样的向量；否则重复投影会覆盖成不同向量。
- watermark 语义：崩溃后索引可能领先于 checkpoint；查询返回的 watermark 应理解为“至少消费到这里”的下界，不是索引的精确位置，除非 ADR-0009 另行定义。
- 实现提示：HNSW 层需要支持按 `episode_id` 覆盖同一节点；如果底层只能追加，使用 tombstone + 周期性重建，并在查询时按 `episode_id` 去重。

### CP8：索引快照写入过程中

#### CP8 崩溃瞬间

- 快照文件可能只有一半，或缺少最后一段/校验和。
- 旧快照和 journal 仍然可用。

#### CP8 结论

- 检测：读取快照时校验 magic/version、长度、`schema_version`、checksum；任何一项失败视为无效。若采用“临时文件 + fsync + rename”，最终路径上不应出现半写快照；半写文件只会出现在临时文件名下，恢复时忽略或清理。
- 重放位置：丢弃无效快照，回退到上一个有效快照的 `last_offset`；从该 offset 重放 journal 直到最新。没有有效快照则从 journal 0 重建。
- 索引状态：无效快照不可用；旧快照和 journal 仍可用。重建完成前查询可能返回旧数据或不可用，watermark 停在旧位置。
- 下一步：验证快照 → 选最后一个有效快照 → 重放 journal → 重建/追平索引 → 写新快照 → 更新 checkpoint。checkpoint 只能引用已经持久化且校验通过的 `snapshot_id`。
- 重复 episode：否；重建/重放仍使用稳定 `episode_id` + 幂等 upsert。
- 不变量：索引是派生视图，可从 journal 重建；快照原子性（临时文件 + fsync + rename + 校验和）；checkpoint 不能引用无效快照；索引故障不影响 Engine。
- 测试方法：在快照写入一半后 `kill -9`；分别测试“最终路径半写”和“临时文件半写”；断言：无效快照被拒绝、上一有效快照 + journal 能追平、重复 episode 数 = 0、Engine 的 run 状态不受影响。
- 顺序约束：先写快照（临时文件 → fsync → rename → fsync 目录）→ 再更新 checkpoint 的 `snapshot_id`。反过来会让 checkpoint 指向不存在的快照。
- checkpoint 自身：也要原子写；如果 checkpoint 损坏，回退到上一个有效 checkpoint，必要时从 journal 重建。
- 对 Engine 的影响：无。Engine 不 import 索引；快照损坏只影响查询新鲜度/可用性。如果进程一起崩了，run 会暂停，但重启后从 journal 恢复，状态不受索引影响。
- 日志截断的边界：MVP 不截断 journal；如果以后截断，需要 episode store 才能重建（见 CONTRACTS 开放问题 #3）。

## 6. 不变量核对

逐点填完后，用这四条检查：

- [ ] 已完成的 activity 在恢复后不会再次产生副作用；结果从 journal 复用，外部副作用靠幂等键收敛。
- [ ] 任意崩溃点恢复后，run 状态与未崩溃执行一致；同一 journal 重放得到相同状态哈希。
- [ ] journal 尾部半条记录可被检测并截断到最后一条完整记录。
- [ ] 索引是派生视图：可以落后、可以重建，任何时刻都不能反向影响执行引擎。

## 7. 相关 ADR

ADR-0006、ADR-0007、ADR-0010 已定稿；其余会直接改变 CP3/CP6/CP7/CP8 的答案，需要在对应 ADR 里定稿：

- ADR-0006（已定稿）：EventId/RunId = ULID；`seq` 每 run 从 0；`ts_ms` 注入时钟；`schema_version`/`error_class` 规则。
- ADR-0010（已定稿）：已 ack 的事件掉电安全；Linux `fsync`，macOS `fsync` + `F_FULLFSYNC`；未 ack 的事件可能丢失。
- ADR-0007（已定稿）：JSONL + 行外 CRC32C 前缀；文件头 magic/`format_version`；尾部截断、中间损坏报错；位置用 `JournalPosition`。
- ADR-0008：payload 内联还是 blob？blob 写入失败时事件怎么写？
- ADR-0009：checkpoint 如何原子落盘？watermark 用什么位置表示？
