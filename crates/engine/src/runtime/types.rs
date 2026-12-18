//! 单写者调度层的数据结构、命令与错误类型。

use schema::{BlobRef, Digest, ErrorClass, StepId, TimerId, WorkflowError};
use thiserror::Error;

use crate::activity::ExecuteError;
use crate::blob::BlobError;
use crate::journal::JournalError;
use crate::replay::{PendingActivity, ReplayError};

/// 结果内联阈值，与 ADR-0008 一致；超过该阈值的结果需先写入内容寻址 blob（由 Activity 执行器接入）。
pub(super) const INLINE_RESULT_LIMIT: usize = 8 * 1024;

/// 外部输入到单写者事件循环的消息。
///
/// 所有变体都由 `RunHandle::send` 送入同一队列，串行完成“事件落盘刷盘 → `on_event` → 命令落盘派发”。
#[derive(Debug)]
pub enum RunInput {
    /// 活动成功完成；结果字节由循环构造 `ActivityCompleted` 事件并落盘。
    ActivityCompleted {
        /// 完成的活动步骤标识符。
        step_id: StepId,
        /// 本次执行的尝试次数，从 1 开始。
        attempt: u32,
        /// 原始结果字节；超过 8 KiB 时由循环先写入 blob store 再记录事件。
        result: Vec<u8>,
    },
    /// 大结果活动成功完成，且 blob 已由执行器提前落盘刷盘；循环校验 blob 后写入 `ActivityCompleted`。
    ActivityCompletedBlob {
        /// 完成的活动步骤标识符。
        step_id: StepId,
        /// 本次执行的尝试次数，从 1 开始。
        attempt: u32,
        /// 原始结果字节的 BLAKE3-256 摘要。
        result_digest: Digest,
        /// 已落盘的内容寻址引用。
        result_ref: BlobRef,
    },
    /// 活动失败；`retry_at_ms` 存在表示计划重试。
    ActivityFailed {
        /// 失败的活动步骤标识符。
        step_id: StepId,
        /// 本次失败的尝试次数，从 1 开始。
        attempt: u32,
        /// 稳定的错误分类，供工作流决定是否重试。
        error_class: ErrorClass,
        /// 下次重试的 Unix 时间戳（毫秒）；为空表示终止重试。
        retry_at_ms: Option<u64>,
    },
    /// 定时器到期触发：由循环内置定时器在到达 `fire_at_ms` 后自动提交；
    /// 外部也可显式送入，处理时会注销同 id 已武装的内部定时器。
    TimerFired {
        /// 到期的定时器标识符。
        timer_id: TimerId,
    },
    /// 外部信号；载荷超过 8 KiB 时由循环先写入 blob store 再记录 `SignalReceived` 事件。
    Signal {
        /// 信号名称，由工作流状态机解释。
        name: String,
        /// 原始信号载荷字节。
        payload: Vec<u8>,
    },
    /// 取消请求；追加 `CancelRequested` 事件并交给状态机决定后续命令，不直接终止循环。
    Cancel,
}

/// 已持久化并刷盘后，派发给执行器或上层运行时的命令。
///
/// 与 `schema::Command` 的区别在于：`ScheduleActivity` 携带了从日志恢复或现场派生的
/// `idempotency_key` 与 `attempt`，确保新调度、重试和崩溃恢复复用同一幂等键。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineCommand {
    /// 请求 Activity 执行器执行外部调用；此时对应的 `ActivityScheduled` 事件已刷盘。
    ScheduleActivity {
        /// 工作流步骤标识符。
        step_id: StepId,
        /// 活动名称。
        name: String,
        /// 原始参数的 BLAKE3-256 摘要，执行器据此解析参数内容。
        params_digest: Digest,
        /// 不超过 8 KiB 的内联参数，与 `params_ref` 必有其一。
        params_inline: Option<Vec<u8>>,
        /// 超过 8 KiB 的外部参数引用。
        params_ref: Option<BlobRef>,
        /// 派生并固化的幂等键，调用外部服务时透传。
        idempotency_key: String,
        /// 单次执行超时时间（毫秒）。
        timeout_ms: u64,
        /// 最大尝试次数上限。
        max_attempts: u32,
        /// 当前尝试次数，从 1 开始；崩溃恢复重发时为日志推导出的次数。
        attempt: u32,
    },
    /// 对应 `TimerSet` 事件已刷盘；循环内置调度器已按 `fire_at_ms` 武装定时器，此命令同时作为
    /// 落盘通知交给上层 `sink`，调用方无需再次登记定时器。
    SetTimer {
        /// 定时器标识符。
        timer_id: TimerId,
        /// 计划触发的 Unix 时间戳（毫秒）。
        fire_at_ms: u64,
    },
    /// 运行已正常结束，通知调用方读取结果；此时 `RunCompleted` 事件已刷盘。
    CompleteRun {
        /// 运行最终结果的原始字节。
        result: Vec<u8>,
    },
    /// 运行业务失败终止，通知调用方；此时 `RunFailed` 事件已刷盘。
    FailRun {
        /// 稳定的错误分类。
        error_class: ErrorClass,
    },
    /// 非幂等写活动结果未知或崩溃恢复，已挂起等待人工裁决；不写终止事件，保持 `ActivityScheduled` 悬挂。
    ActivitySuspended {
        /// 挂起的活动步骤标识符。
        step_id: StepId,
        /// 挂起时的尝试次数。
        attempt: u32,
        /// 挂起原因说明。
        reason: String,
    },
}

impl EngineCommand {
    pub(super) fn from_pending(pending: PendingActivity) -> Self {
        Self::ScheduleActivity {
            step_id: pending.step_id,
            name: pending.name,
            params_digest: pending.params_digest,
            params_inline: pending.params_inline,
            params_ref: pending.params_ref,
            idempotency_key: pending.idempotency_key,
            timeout_ms: pending.timeout_ms,
            max_attempts: pending.max_attempts,
            attempt: pending.attempt,
        }
    }
}

/// 事件循环启动或运行错误。
#[derive(Debug, Error)]
pub enum RunError {
    /// Journal 读写、刷盘或序号校验失败。
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// 启动重放失败，含代码漂移导致的 `NonDeterministic`；日志未被修改。
    #[error(transparent)]
    Replay(#[from] ReplayError),
    /// 工作流状态机在处理已落盘事件时返回业务错误。
    #[error(transparent)]
    Workflow(#[from] WorkflowError),
    /// 活动结果或参数超过 8 KiB 内联上限，但未配置 blob store。
    #[error("payload exceeds {INLINE_RESULT_LIMIT} bytes; blob store required")]
    BlobRequired,
    /// 内容寻址 blob 写入、读取或校验失败。
    #[error(transparent)]
    Blob(#[from] BlobError),
    /// 活动注册表或执行器配置错误。
    #[error(transparent)]
    Execute(#[from] ExecuteError),
    /// 事件循环任务已退出或后台任务异常终止，后续输入无法处理。
    #[error("run loop is closed")]
    Closed,
}
