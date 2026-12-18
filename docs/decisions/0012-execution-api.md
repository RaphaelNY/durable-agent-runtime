# ADR-0012：Execution API、内存适配器与事件 schema v2

- 日期：2026-12-16
- 状态：接受

## 背景

P1 第 6 步需要为 harness 提供执行端口：start / signal / query / cancel / capabilities，
并让同一套 conformance suite 同时验证 durable runtime 与内存适配器（ADR-0004 §3）。
现有事件类型缺少启动输入字节、外部信号与取消请求，查询也缺少稳定的状态摘要定义。

## 选项

1. **把执行端口放在 engine 内**：改动最少；未来第二个后端必须依赖 engine。
2. **放在 schema crate**：不增加 crate；schema 同时承载事件模型与平台执行端口。
3. **新增 execution crate**：端口 trait、类型、内存适配器与 conformance suite 放
   `crates/execution`；engine 依赖它实现 durable 适配器。

事件演进同样有三种选择：升级到 schema_version 2 并迁移 v1；按未发布先例保持 v1 增加事件；
v0 不扩展事件、signal 复用已有外部输入。取消也有“状态机处理非终止事件”“系统终止事件”“复用
RunFailed(Cancelled)”三种路线。

## 决定

### 1. 新增 `crates/execution`

- 依赖方向：`schema ← execution ← engine`。
- `Execution` trait 提供 `capabilities`、`start`、`signal`、`query`、`cancel` 五个操作；
  请求与响应类型为 `StartRequest`、`Signal`、`RunView`、`RunStatus`、`Capabilities`。
- `WorkflowCatalog` / `ErasedWorkflow` 按名称创建工作流实例，durable 与内存适配器共用同一目录。
- `MemoryRuntime` 作为测试替身，在进程内维护事件序列与工作流实例，`durable = false`。
- `conformance` 模块导出固定工作流目录与套件函数，engine 集成测试分别对两种适配器调用同一套件。

### 2. 事件 schema v2

- `RunStarted` 增加 `input_inline` / `input_ref`，沿用 ADR-0008 的 8 KiB 阈值与 blob 先写顺序。
- 新增 `SignalReceived { name, payload_digest, payload_inline, payload_ref }`。
- 新增非终止事件 `CancelRequested`。
- `schema_version` 从 1 升到 2；`schema::upgrade_event` 把 v1 事件纯迁移到当前表示，
  Journal 在 `open`、`read_events`、`read_events_readonly` 读取路径统一升级，新写入事件为 v2。
- 重放与启动恢复前，Engine 解析 `RunStarted.input_ref` 与 `SignalReceived.payload_ref`，
  校验摘要后替换为内联字节再交给 Workflow。

### 3. 取消由状态机处理

- `cancel` 作为 `RunInput::Cancel` 进入单写者循环，追加 `CancelRequested` 后调用
  `Workflow::on_event`，不直接终止循环。
- 状态机返回 `FailRun { error_class: Cancelled }` 时写入 `RunFailed` 终止；若返回空命令则保持运行，
  之后到达的活动结果仍会写成事件，由状态机决定是否采纳，符合 CONTRACTS §5。
- 对已终止 run 重复 cancel 幂等返回成功；对已终止 run signal 返回 `RunTerminal`。

### 4. query 返回状态摘要

- `RunView` 包含 `run_id`、`workflow`、`status`、`last_seq`、`state_hash`。
- `status` 取值：`Running`、`Completed { result_digest }`、`Failed { error_class }`、`Cancelled`。
  结果字节不进入查询契约，持久事实只保留摘要。
- durable 适配器通过只读扫描日志已验证前缀并重放计算状态，不截断、不修改日志，运行中允许暂时落后；
  内存适配器保存事件序列并调用同一 `Workflow` 得到一致状态摘要。

### 5. durable 适配器布局

- 每个 run 使用独立目录 `<root>/runs/<run_id>/journal.jsonl` 与共享 `<root>/blobs/`，
  与当前单 run 单写者事件循环匹配。
- start 按“写入输入 blob（超阈值时）→ append `RunStarted` → 启动循环”的顺序执行；
  query 使用只读扫描，不与写者争用文件截断；signal / cancel 通过 `RunHandle::send` 串行提交。
- v0 在进程重启后可通过 query 读取磁盘状态；signal / cancel 需要进程内仍持有 run 句柄。

## 后果

- 变简单：harness 只依赖 `Execution` trait；两种适配器由同一套 conformance 断言约束；
  v1 日志可继续读取并自动升级。
- 变复杂：事件 schema 进入 v2 并长期保留迁移函数；取消流程要求工作流实现 `CancelRequested` 处理；
  durable 适配器每个 run 独立 journal，后续多 run 单文件或快照需要重新设计目录映射。
- 需要后续验证的假设：harness 对 query 自定义状态的需求、并发运行大量 run 时的句柄管理、
  以及重启后重新挂载 run 循环以支持 signal / cancel。
