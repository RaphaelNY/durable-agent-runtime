//! 执行端口类型与 `Execution` trait。

use std::future::Future;

use schema::{Digest, ErrorClass, RunId};
use thiserror::Error;

/// 适配器声明的可选能力，供调用方与 conformance suite 做能力协商。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// 是否跨进程持久化状态与崩溃后可恢复。
    pub durable: bool,
    /// 是否支持向运行中的工作流投递外部信号。
    pub signals: bool,
    /// 是否支持由后端自动驱动定时器到期。
    pub timers: bool,
    /// 是否支持取消请求与 `CancelRequested` 事件。
    pub cancel: bool,
}

/// 启动一个 run 的请求。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartRequest {
    /// 工作流目录中注册的工作流名称。
    pub workflow: String,
    /// 工作流输入字节；工作流通过 `RunStarted` 事件内联字节读取。
    pub input: Vec<u8>,
}

/// 投递给运行中工作流的外部信号。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signal {
    /// 信号名称，由工作流状态机解释。
    pub name: String,
    /// 原始信号载荷字节。
    pub payload: Vec<u8>,
}

/// query 返回的 run 终态或运行中状态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunStatus {
    /// run 尚未写入终止事件。
    Running,
    /// `RunCompleted` 已写入；只返回持久化的事件摘要，不返回结果原始字节。
    Completed {
        /// 最终结果的 BLAKE3-256 摘要。
        result_digest: Digest,
    },
    /// `RunFailed` 已写入且错误分类不是 `Cancelled`。
    Failed {
        /// 稳定的错误分类。
        error_class: ErrorClass,
    },
    /// `RunFailed { error_class: Cancelled }` 已写入。
    Cancelled,
}

/// query 返回的状态摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunView {
    /// 运行标识符。
    pub run_id: RunId,
    /// 工作流名称。
    pub workflow: String,
    /// 当前运行状态。
    pub status: RunStatus,
    /// 日志中最后一条有效事件的 `seq`。
    pub last_seq: u64,
    /// 从已持久化事件重放得到的工作流状态哈希。
    pub state_hash: Digest,
}

/// 执行端口统一错误。
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ExecutionError {
    /// 指定 run 不存在。
    #[error("run not found: {0}")]
    RunNotFound(RunId),
    /// 指定 run 已终止，不能再接收信号。
    #[error("run is terminal: {0}")]
    RunTerminal(RunId),
    /// 工作流目录中不存在指定名称。
    #[error("unknown workflow: {0}")]
    UnknownWorkflow(String),
    /// 当前适配器能力不支持该操作。
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    /// 后端内部错误（存储、重放、工作流或驱动失败）。
    #[error("backend error: {0}")]
    Backend(String),
}

/// Execution API：harness 与适配器之间的执行端口。
///
/// 约定：
/// - `start` 每次分配新的 `RunId` 并记录 `RunStarted` 输入事件，重复调用创建不同 run；
/// - `signal` 与 `cancel` 会被串行交给该 run 的单写者处理，重复 signal 按普通事件追加；
/// - 对已终止 run 重复 `cancel` 幂等成功，对已终止 run `signal` 返回 `RunTerminal`；
/// - `query` 返回已持久化前缀的状态摘要，运行中可能暂时落后于最新一次写入。
pub trait Execution: Send + Sync {
    /// 返回适配器能力声明；同一实例重复调用结果一致。
    fn capabilities(&self) -> Capabilities;

    /// 新建 run 并写入输入事件。
    ///
    /// 错误条件：工作流名称未注册返回 `UnknownWorkflow`；后端写入失败返回 `Backend`。
    fn start(
        &self,
        request: StartRequest,
    ) -> impl Future<Output = Result<RunId, ExecutionError>> + Send;

    /// 向指定 run 投递信号。
    ///
    /// 错误条件：run 不存在返回 `RunNotFound`；run 已终止返回 `RunTerminal`。
    /// 信号事件刷盘并完成命令处理后才返回；后端失败返回 `Backend`。
    fn signal(
        &self,
        run_id: RunId,
        signal: Signal,
    ) -> impl Future<Output = Result<(), ExecutionError>> + Send;

    /// 查询 run 的状态摘要。
    ///
    /// 错误条件：run 不存在返回 `RunNotFound`；后端读取或重放失败返回 `Backend`。
    fn query(&self, run_id: RunId) -> impl Future<Output = Result<RunView, ExecutionError>> + Send;

    /// 请求取消指定 run。
    ///
    /// 取消以 `CancelRequested` 事件进入工作流状态机，由状态机决定清理与终止；
    /// 对已终止 run 重复调用返回 `Ok(())`，run 不存在返回 `RunNotFound`。
    fn cancel(&self, run_id: RunId) -> impl Future<Output = Result<(), ExecutionError>> + Send;
}
