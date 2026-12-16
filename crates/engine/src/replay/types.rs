//! 重放层的数据结构、命令签名与错误类型。

use schema::{
    BlobRef, Command, Digest, ErrorClass, EventEnvelope, EventKind, StepId, TimerId, Workflow,
    WorkflowError,
};
use thiserror::Error;

/// 命令的轻量签名，用于在重放分歧时对比“历史日志记录的命令”与“当前代码产出的命令”。
///
/// 原始 [`Command`] 携带完整的参数或结果字节，直接放进错误信息会导致日志膨胀且难以定位问题；
/// 本类型只保留判定分歧所需的标识、名称与 BLAKE3 摘要，便于打印日志和断言。
/// 通过 `From<&Command>` 从当前代码产出构造，或通过 `From<&EventEnvelope>` 从历史事件还原。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandSignature {
    /// 调度外部活动的签名，对应 `Command::ScheduleActivity` 与 `EventKind::ActivityScheduled`。
    ScheduleActivity {
        /// 工作流步骤标识符。
        step_id: StepId,
        /// 活动名称，如 `"llm.decide"`。
        name: String,
        /// 活动原始参数的 BLAKE3-256 摘要。
        params_digest: Digest,
        /// 单次执行超时时间（毫秒）。
        timeout_ms: u64,
        /// 最大尝试次数上限。
        max_attempts: u32,
    },
    /// 设定定时器的签名，对应 `Command::SetTimer` 与 `EventKind::TimerSet`。
    SetTimer {
        /// 定时器标识符。
        timer_id: TimerId,
        /// 计划触发的 Unix 时间戳（毫秒）。
        fire_at_ms: u64,
    },
    /// 正常结束运行的签名，对应 `Command::CompleteRun` 与 `EventKind::RunCompleted`。
    CompleteRun {
        /// 运行最终结果的 BLAKE3-256 摘要。
        result_digest: Digest,
    },
    /// 业务失败终止运行的签名，对应 `Command::FailRun` 与 `EventKind::RunFailed`。
    FailRun {
        /// 稳定的错误分类。
        error_class: ErrorClass,
    },
}

impl From<&Command> for CommandSignature {
    fn from(cmd: &Command) -> Self {
        match cmd {
            Command::ScheduleActivity {
                step_id,
                name,
                params,
                timeout_ms,
                max_attempts,
            } => Self::ScheduleActivity {
                step_id: *step_id,
                name: name.clone(),
                params_digest: Digest::of_bytes(params),
                timeout_ms: *timeout_ms,
                max_attempts: *max_attempts,
            },
            Command::SetTimer {
                timer_id,
                fire_at_ms,
            } => Self::SetTimer {
                timer_id: *timer_id,
                fire_at_ms: *fire_at_ms,
            },
            Command::CompleteRun { result } => Self::CompleteRun {
                result_digest: Digest::of_bytes(result),
            },
            Command::FailRun { error_class } => Self::FailRun {
                error_class: *error_class,
            },
        }
    }
}

impl From<&EventEnvelope> for CommandSignature {
    fn from(event: &EventEnvelope) -> Self {
        match &event.kind {
            EventKind::ActivityScheduled {
                step_id,
                name,
                params_digest,
                timeout_ms,
                max_attempts,
                ..
            } => Self::ScheduleActivity {
                step_id: *step_id,
                name: name.clone(),
                params_digest: *params_digest,
                timeout_ms: *timeout_ms,
                max_attempts: *max_attempts,
            },
            EventKind::TimerSet {
                timer_id,
                fire_at_ms,
            } => Self::SetTimer {
                timer_id: *timer_id,
                fire_at_ms: *fire_at_ms,
            },
            EventKind::RunCompleted { result_digest } => Self::CompleteRun {
                result_digest: *result_digest,
            },
            EventKind::RunFailed { error_class } => Self::FailRun {
                error_class: *error_class,
            },
            other => panic!("not a command event: {other:?}"),
        }
    }
}

/// 已从历史日志中调度、但尚未收到完成或终止失败事件的活动。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingActivity {
    /// 工作流步骤标识符。
    pub step_id: StepId,
    /// 活动名称。
    pub name: String,
    /// 原始参数的 BLAKE3-256 摘要。
    pub params_digest: Digest,
    /// 不超过 8 KiB 的内联参数。
    pub params_inline: Option<Vec<u8>>,
    /// 超过 8 KiB 的外部参数引用。
    pub params_ref: Option<BlobRef>,
    /// 调度时固化的幂等键，恢复重发时保持不变。
    pub idempotency_key: String,
    /// 单次执行超时时间（毫秒）。
    pub timeout_ms: u64,
    /// 最大尝试次数上限。
    pub max_attempts: u32,
    /// 下一次执行的尝试次数，从 1 开始；已记录的可重试失败会推进该值。
    pub attempt: u32,
}

/// 已设定但尚未触发的定时器。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingTimer {
    /// 定时器标识符。
    pub timer_id: TimerId,
    /// 计划触发的 Unix 时间戳（毫秒）；恢复时已过期则应立即触发。
    pub fire_at_ms: u64,
}

/// 重放结果。
#[derive(Debug)]
pub struct ReplayOutcome<W: Workflow> {
    /// 重放后的工作流实例（包含最新 `State`）。
    pub workflow: W,
    /// 最后一条有效事件的 `seq`；空日志为 0。
    pub last_seq: u64,
    /// 日志末尾已产生但尚未落盘的命令，恢复后需要补写。
    pub pending_commands: Vec<Command>,
    /// 已落盘调度但未完成的活动，恢复后需要以原幂等键重新派发。
    pub pending_activities: Vec<PendingActivity>,
    /// 已设定但未触发的定时器，恢复后需要重新武装或立即触发。
    pub pending_timers: Vec<PendingTimer>,
}

/// 重放错误。
#[derive(Debug, Error)]
pub enum ReplayError {
    /// 当前代码产出的命令与历史记录不一致；调用方应暂停该 run 并保留日志，禁止写入 `RunFailed`。
    #[error("non-deterministic replay at seq {seq}")]
    NonDeterministic {
        /// 检测到分歧的历史事件序号。
        seq: u64,
        /// 历史日志在该位置记录的命令签名；历史在此处无命令时为空。
        expected: Vec<CommandSignature>,
        /// 当前工作流代码在该步骤产出的全部命令签名。
        actual: Vec<CommandSignature>,
    },
    /// 工作流状态机自身报错。
    #[error(transparent)]
    Workflow(#[from] WorkflowError),
    /// 输入事件切片存在序号缺口或乱序。
    #[error("seq mismatch: expected {expected}, got {actual}")]
    SeqMismatch {
        /// 期望的连续序号。
        expected: u64,
        /// 实际遇到的事件序号。
        actual: u64,
    },
    /// 事件 `schema_version` 不受支持。
    #[error("unsupported event schema version: {0}")]
    UnsupportedSchemaVersion(u16),
}
