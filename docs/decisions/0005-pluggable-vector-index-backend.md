# ADR-0005：向量索引后端保持可替换，SurrealDB 作为候选第二实现

- 日期：2026-12-08
- 状态：提议

## 背景

`VectorIndex` trait（upsert / search / snapshot / restore）目前只服务自写 HNSW（P3）和暴力索引（P2）。若 trait 签名在 P2/P3 中逐渐贴合自写实现的物理形态（如快照格式、校验和、内存布局细节），未来引入外部向量后端时会需要返工。同时评估了 SurrealDB（Rust 原生、可嵌入式、HNSW 参数 M/EFC/M0 与 efSearch 语义对齐）作为候选，结论是适配性高，但接入时机在 P5。

## 选项

1. **trait 只按当前需求设计，P5 接入时再改签名**：省事，但届时改动会波及 P2/P3 已有实现与测试。
2. **现在就把 SurrealDB 接进来当主索引**：能力现成，但会消解 P3"从零实现 HNSW"的学习目标，且 SurrealDB 内部的 fsync / snapshot 原子性语义是黑盒，不满足学习要求。
3. **P0 定契约时即按"多后端可替换"约束设计 trait，SurrealDB 延后到 P5 作为第二实现**：现在只付出设计约束的成本，未来接入不动已有代码。

## 决定

选 3。设计约束记录如下，写进 P0 的索引契约：

- `snapshot` / `restore` 的抽象以"逻辑快照"表述（可序列化的不透明句柄），不暴露自写格式的文件布局、校验和算法等物理细节；校验和、原子写（临时文件 + fsync + rename）属于各实现的内部职责，不进 trait 签名。
- `search` 的参数（k、ef/搜索努力、filter）使用与实现无关的通用表述，允许后端映射到各自的算子（如 SurrealDB 的 `<|K, EF|>`）。
- embedder 始终留在调用方（engine/memory 侧），任何后端只接收已生成的向量——保证确定性 hash embedder 可复用，后端可替换。
- 红线不变：journal 与执行状态不交给外部数据库；"日志是事实来源，索引是派生视图"的命题对所有后端成立，重建路径（删索引 → 从 journal 重放）必须可用。

P5 落地形态：`SurrealVectorIndex`，嵌入式（同进程，藏在 trait 后，角色 A），不替换自写 HNSW；P3 benchmark 加入"自写 HNSW vs SurrealDB HNSW vs 暴力索引"三方对照。

## 后果

- 变简单的地方：P5 接入 SurrealDB（或其他向量库）时预期零 trait 改动；每个后端天然成为其他后端的测试对照（用例可交叉验证）。
- 变复杂的地方：P0 设计 trait 时要多做一层抽象判断，"哪些细节进签名、哪些留给实现"需要克制。
- 需要后续验证的假设：SurrealDB 的 export/backup 能否满足 snapshot 的原子性与恢复语义（P5 前 spike）；嵌入式后端的落盘语义是否影响 watermark 叙事。
- 如果重做会改什么：若 P3 发现逻辑快照抽象掩盖了自写 HNSW 的关键验证点（如快照损坏检测），允许为自写实现增加一个内部扩展 trait，但不污染公开契约。
