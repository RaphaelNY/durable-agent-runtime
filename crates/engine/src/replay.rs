//! 纯同步确定性重放器。
//!
//! - **职责**：按 `seq` 顺序驱动 `Workflow::on_event`，将工作流产出的命令与日志中的历史命令事件逐一比对。
//! - **崩溃恢复**：重放结束时，`pending_activities` 保存已落盘调度但未完成的步骤（对应 CP4/CP5），
//!   `pending_commands` 保存已产生但未及落盘的命令（对应 CP1），由上层单写者循环分别重发或补写。
//! - **非确定性处理**：命令参数、顺序或数量与历史不一致时返回 `ReplayError::NonDeterministic`，
//!   不修改日志，也不写入 `RunFailed`。

use std::collections::{BTreeMap, BTreeSet};

use schema::{
    Command, Digest, ErrorClass, EventEnvelope, EventKind, IdempotencyKey, RunId, StepId, TimerId,
    Workflow, WorkflowError,
};
use thiserror::Error;

const SUPPORTED_SCHEMA_VERSION: u16 = 1;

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
                ..
            } => Self::ScheduleActivity {
                step_id: *step_id,
                name: name.clone(),
                params_digest: Digest::of_bytes(params),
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

/// 已从历史日志中调度、但尚未收到完成或终止失败事件的活动。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingActivity {
    pub step_id: StepId,
    pub name: String,
    pub params_digest: Digest,
    pub idempotency_key: String,
    pub timeout_ms: u64,
    pub max_attempts: u32,
    /// 下一次执行的尝试次数，从 1 开始；已记录的可重试失败会推进该值。
    pub attempt: u32,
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
    SeqMismatch { expected: u64, actual: u64 },
    /// 事件 `schema_version` 不受支持。
    #[error("unsupported event schema version: {0}")]
    UnsupportedSchemaVersion(u16),
}

/// 对单个 run 的有序事件切片执行确定性重放。
///
/// 输入约束：`events` 必须属于同一 `run_id` 且按 `seq` 连续递增；空切片返回初始状态。
/// 本函数纯内存执行，不访问 Journal 或外部系统，同一输入重复调用结果一致。
pub fn replay<W: Workflow>(
    mut workflow: W,
    events: &[EventEnvelope],
) -> Result<ReplayOutcome<W>, ReplayError> {
    let mut matched_command_seqs = BTreeSet::new();
    let mut pending_activities: BTreeMap<StepId, PendingActivity> = BTreeMap::new();
    let mut pending_commands = Vec::new();
    let mut last_seq = 0;

    for (idx, event) in events.iter().enumerate() {
        if event.schema_version != SUPPORTED_SCHEMA_VERSION {
            return Err(ReplayError::UnsupportedSchemaVersion(event.schema_version));
        }
        if idx > 0 {
            let expected = events[idx - 1].seq + 1;
            if event.seq != expected {
                return Err(ReplayError::SeqMismatch {
                    expected,
                    actual: event.seq,
                });
            }
        }
        last_seq = event.seq;

        match &event.kind {
            EventKind::ActivityScheduled {
                step_id,
                name,
                params_digest,
                idempotency_key,
                timeout_ms,
                max_attempts,
            } => {
                if matched_command_seqs.remove(&event.seq) {
                    pending_activities.insert(
                        *step_id,
                        PendingActivity {
                            step_id: *step_id,
                            name: name.clone(),
                            params_digest: *params_digest,
                            idempotency_key: idempotency_key.clone(),
                            timeout_ms: *timeout_ms,
                            max_attempts: *max_attempts,
                            attempt: 1,
                        },
                    );
                } else {
                    return Err(unexpected_history_command(event));
                }
            }
            EventKind::TimerSet { .. }
            | EventKind::RunCompleted { .. }
            | EventKind::RunFailed { .. } => {
                if !matched_command_seqs.remove(&event.seq) {
                    return Err(unexpected_history_command(event));
                }
            }
            EventKind::ActivityCompleted { step_id, .. } => {
                pending_activities.remove(step_id);
            }
            EventKind::ActivityFailed {
                step_id,
                attempt,
                retry_at_ms,
                ..
            } => {
                if retry_at_ms.is_some() {
                    if let Some(pending) = pending_activities.get_mut(step_id) {
                        pending.attempt = attempt + 1;
                    }
                } else {
                    pending_activities.remove(step_id);
                }
            }
            EventKind::RunStarted { .. } | EventKind::TimerFired { .. } => {}
        }

        let commands = workflow.on_event(event)?;
        let mut lookahead = 1;
        for cmd in &commands {
            match events.get(idx + lookahead) {
                Some(hist) if is_command_event(&hist.kind) => {
                    if !command_matches(cmd, hist) {
                        return Err(ReplayError::NonDeterministic {
                            seq: hist.seq,
                            expected: vec![CommandSignature::from(cmd)],
                            actual: commands.iter().map(CommandSignature::from).collect(),
                        });
                    }
                    matched_command_seqs.insert(hist.seq);
                    lookahead += 1;
                }
                Some(hist) => {
                    return Err(ReplayError::NonDeterministic {
                        seq: hist.seq,
                        expected: vec![],
                        actual: commands.iter().map(CommandSignature::from).collect(),
                    });
                }
                None => {
                    // 已追平日志头部：这些命令尚未持久化，交由上层单写者循环补写。
                    pending_commands.push(cmd.clone());
                }
            }
        }
    }

    Ok(ReplayOutcome {
        workflow,
        last_seq,
        pending_commands,
        pending_activities: pending_activities.into_values().collect(),
    })
}

fn is_command_event(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::ActivityScheduled { .. }
            | EventKind::TimerSet { .. }
            | EventKind::RunCompleted { .. }
            | EventKind::RunFailed { .. }
    )
}

fn command_matches(cmd: &Command, hist: &EventEnvelope) -> bool {
    let expected_key =
        |run_id: RunId, step_id: StepId| IdempotencyKey::derive(run_id, step_id).to_string();
    match (cmd, &hist.kind) {
        (
            Command::ScheduleActivity {
                step_id,
                name,
                params,
                timeout_ms,
                max_attempts,
            },
            EventKind::ActivityScheduled {
                step_id: hist_step,
                name: hist_name,
                params_digest,
                idempotency_key,
                timeout_ms: hist_timeout,
                max_attempts: hist_attempts,
            },
        ) => {
            step_id == hist_step
                && name == hist_name
                && *params_digest == Digest::of_bytes(params)
                && timeout_ms == hist_timeout
                && max_attempts == hist_attempts
                && *idempotency_key == expected_key(hist.run_id, *step_id)
        }
        (
            Command::SetTimer {
                timer_id,
                fire_at_ms,
            },
            EventKind::TimerSet {
                timer_id: hist_id,
                fire_at_ms: hist_at,
            },
        ) => timer_id == hist_id && fire_at_ms == hist_at,
        (Command::CompleteRun { result }, EventKind::RunCompleted { result_digest }) => {
            *result_digest == Digest::of_bytes(result)
        }
        (
            Command::FailRun { error_class },
            EventKind::RunFailed {
                error_class: hist_class,
            },
        ) => error_class == hist_class,
        _ => false,
    }
}

fn unexpected_history_command(hist: &EventEnvelope) -> ReplayError {
    ReplayError::NonDeterministic {
        seq: hist.seq,
        expected: vec![CommandSignature::from(hist)],
        actual: vec![],
    }
}

impl From<&EventEnvelope> for CommandSignature {
    fn from(event: &EventEnvelope) -> Self {
        match &event.kind {
            EventKind::ActivityScheduled {
                step_id,
                name,
                params_digest,
                ..
            } => Self::ScheduleActivity {
                step_id: *step_id,
                name: name.clone(),
                params_digest: *params_digest,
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
