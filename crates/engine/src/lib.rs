//! 持久化执行引擎。
//!
//! - **职责**：提供可崩溃恢复的 Journal、确定性状态机重放与活动调度（当前已实现 Journal）。
//! - **事实来源**：Journal 是执行状态的唯一事实来源；语义记忆向量索引是 Journal 的异步派生视图，
//!   允许落后与重建，引擎不依赖也不等待索引。
//! - **并发模型**：Journal 为单写者顺序追加；接入 Tokio 时由调用方通过 `spawn_blocking` 串行化磁盘与刷盘操作。

pub mod journal;
pub mod replay;
pub mod run_loop;
