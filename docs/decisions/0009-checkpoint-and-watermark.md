# ADR-0009：Checkpoint 原子写、Watermark 与状态快照版本

- 日期：2026-12-11
- 状态：接受

## 背景

Indexer 异步消费全局 Journal（MVP 为单 segment，`JournalPosition { segment_id, offset }`）。崩溃矩阵有两个关键边界：

- CP7：索引 upsert 成功、checkpoint 未落盘时崩溃，重启重放不能产生重复 episode。
- CP8：索引快照写一半时崩溃，必须能回退到有效快照或从 Journal 重建。

同时，Workflow 的 `State` 将来会升级，状态快照需要版本约束，避免旧快照被新代码误读。

## 选项

1. **直接覆盖写单个 checkpoint 文件**：实现最简；崩溃可能留下半写 JSON，丢失消费进度。
2. **每批消费都重写完整索引快照**：一致性直观；索引变大后写放大严重，拖慢消费。
3. **checkpoint 独立原子小文件 + 索引快照周期写 + 稳定 episode_id 幂等 upsert**：崩溃后靠重放追平，写放大可控。

## 决定

选 3。

### 1. Checkpoint 结构与原子写

```rust
struct Checkpoint {
    format_version: u16,             // 1
    indexer_id: String,              // 如 "hnsw_indexer"
    last_position: JournalPosition,  // 下一条待读位置 { segment_id, offset }
    snapshot_id: Option<u64>,        // 已持久化且校验通过的索引快照 id
    schema_version: u16,             // 投影/索引 schema 版本
    checksum: Digest,                // 对上述字段 canonical 编码的 BLAKE3-256
}
```

- 写入顺序：序列化 → 写 `checkpoint.<indexer_id>.tmp` → fsync 文件 → rename 覆盖正式文件 → fsync 父目录。
- 读取时校验 `format_version`、`schema_version` 与 `checksum`；正式文件损坏时回退到上一有效 checkpoint（或备份文件），都没有则从 Journal 0 重建。

### 2. 推进顺序不变量

**checkpoint 只能落后于索引，绝不能领先于索引。**

1. Indexer 批量消费事件 → 投影 episode → 计算 embedding → 执行幂等 upsert（`episode_id = hash(run_id, seq)`），并确认索引数据已按后端策略持久化。
2. 再按上述原子流程推进 checkpoint。
3. 崩溃发生在 1 与 2 之间（CP7）：重启从旧 checkpoint 重放，同一 `episode_id` 覆盖同一节点，索引条目数不增加。

### 3. Watermark 语义

- 查询返回的 `watermark: JournalPosition` 表示**已确认持久化消费进度的下界**，取最近一次成功落盘的 checkpoint 位置。
- 崩溃恢复后，索引实际内容可能领先于 watermark；调用方只能把 watermark 当作“至少消费到这里”的保证。
- 全局 Journal 按物理位置单调推进；提供 `wait_for_watermark(target)` 供需要读己之写的工作流显式等待。

### 4. 快照原子替换与状态版本

- **索引快照**：写临时文件 → fsync → rename → fsync 父目录 → 再更新 checkpoint 的 `snapshot_id`。校验 magic、`format_version`、`schema_version`、checksum 任一项失败即丢弃，回退上一有效快照 + Journal 追平。
- **Run 状态快照**：头部包含 `magic`、`format_version`、`workflow`、`workflow_version`、`state_schema_version`、`last_seq: u64`、`state_hash: Digest`。
- `state_hash` 用 canonical 编码（`BTreeMap` / 固定字段顺序，排除 `event_id`、`ts_ms` 等运行期字段）计算 BLAKE3-256。
- 加载 run 快照时，`workflow_version` 或 `state_schema_version` 不匹配直接忽略该快照，从更早的有效快照或 Journal 开头重放。
- **日志保留**：MVP 不截断 Journal；未来分段后，按 `min(有效 run 快照位置, 所有 consumer checkpoint)` 清理完整 segment。

## 后果

- 变简单：checkpoint 与快照损坏均可检测、可回退；watermark 语义单一；状态结构升级不会卡死恢复。
- 变复杂：每批消费多一次小文件 fsync；run 快照需要维护 `workflow_version` 与 `state_schema_version`。
- 需要后续验证的假设：checkpoint 批次大小对 fsync 开销与崩溃追平时间的影响（P2 实测）。
- 如果重做会改什么：若单文件 checkpoint 的目录 fsync 成为瓶颈，可改为环形双槽位 checkpoint 文件，接口不变。

## 参考

- `docs/CONTRACTS.md` §6、§8
- `docs/CRASH_MATRIX.md` CP7、CP8
- ADR-0002（日志是事实来源，索引是派生视图）
- ADR-0007（`JournalPosition` 定义）
