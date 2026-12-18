//! 持久化执行引擎。
//!
//! - **职责**：提供可崩溃恢复的 Journal、确定性状态机重放与单写者调度循环。
//! - **事实来源**：Journal 是执行状态的唯一事实来源；语义记忆向量索引是 Journal 的异步派生视图，
//!   允许落后与重建，引擎不依赖也不等待索引。
//! - **并发模型**：Journal 为单写者顺序追加；每个 run 由 `runtime` 中的单写者循环串行推进。
//! - **模块划分**：`journal`（日志存储与恢复）、`replay`（确定性重放）、`runtime`（事件循环、命令派发与定时器调度）、`durable`（Execution API 持久化适配器）。

pub(crate) mod fsync;
pub(crate) mod test_hooks;

pub mod activity;
pub mod blob;
pub mod durable;
pub mod journal;
pub mod replay;
pub mod runtime;
