//! 执行端口（Execution API）与适配器契约。
//!
//! - **职责**：定义 harness 使用的执行操作（start / signal / query / cancel / capabilities）、
//!   可复用的工作流目录接口、内存适配器与 conformance suite。
//! - **依赖方向**：只依赖 `schema`；`engine` 依赖本 crate 实现 durable 适配器，
//!   其他后端实现同一端口即可替换，不依赖具体引擎。
//! - **并发假设**：适配器必须支持在 `Send + Sync` 环境中共享，所有操作串行化到每个 run 的
//!   单写者语义；调用方可并发调用不同 run 的操作。
//! - **失败语义**：未知 run 返回 `ExecutionError::RunNotFound`；对已终止 run 发送 signal 返回
//!   `ExecutionError::RunTerminal`；对已终止 run 重复 cancel 幂等返回成功；未知工作流返回
//!   `ExecutionError::UnknownWorkflow`；后端内部错误统一包装为 `ExecutionError::Backend`。
//! - **能力协商**：`Capabilities` 声明适配器支持的能力；conformance suite v0 强制要求
//!   `signals` 与 `cancel`，不驱动定时器，因此 `timers` 仅由调用方按能力查询决定是否使用。

mod api;
mod memory;
mod workflow;

pub mod conformance;

pub use api::{Capabilities, Execution, ExecutionError, RunStatus, RunView, Signal, StartRequest};
pub use memory::MemoryRuntime;
pub use workflow::{ErasedWorkflow, WorkflowCatalog, WorkflowLibrary};
