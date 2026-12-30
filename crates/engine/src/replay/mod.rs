//! 纯同步确定性重放器。
//!
//! - **职责**：按 `seq` 顺序驱动 `Workflow::on_event`，将工作流产出的命令与日志中的历史命令事件逐一比对。
//! - **崩溃恢复**：重放结束时，`pending_activities` 保存已落盘调度但未完成的步骤（对应 CP4/CP5），
//!   `pending_timers` 保存已设定但未触发的定时器（恢复后由 runtime 立即触发或重新武装），
//!   `pending_commands` 保存已产生但未及落盘的命令（对应 CP1），由上层单写者循环分别重发或补写。
//! - **非确定性处理**：命令参数、顺序或数量与历史不一致时返回 `ReplayError::NonDeterministic`，
//!   不修改日志，也不写入 `RunFailed`。

mod types;

pub use types::{CommandSignature, PendingActivity, PendingTimer, ReplayError, ReplayOutcome};

use std::collections::{BTreeMap, BTreeSet};

use schema::{
    CURRENT_SCHEMA_VERSION, Command, Digest, EventEnvelope, EventKind, IdempotencyKey, RunId,
    StepId, TimerId, Workflow,
};

const SUPPORTED_SCHEMA_VERSION: u16 = CURRENT_SCHEMA_VERSION;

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
    let mut pending_timers: BTreeMap<TimerId, PendingTimer> = BTreeMap::new();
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
                params_inline,
                params_ref,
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
                            params_inline: params_inline.clone(),
                            params_ref: params_ref.clone(),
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
            EventKind::TimerSet {
                timer_id,
                fire_at_ms,
            } => {
                if matched_command_seqs.remove(&event.seq) {
                    // 同一 timer_id 重复设定表示重置截止时间，后写入的事件覆盖先前登记。
                    pending_timers.insert(
                        *timer_id,
                        PendingTimer {
                            timer_id: *timer_id,
                            fire_at_ms: *fire_at_ms,
                        },
                    );
                } else {
                    return Err(unexpected_history_command(event));
                }
            }
            EventKind::RunCompleted { .. } | EventKind::RunFailed { .. } => {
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
            EventKind::TimerFired { timer_id } => {
                // 触发事件在日志中落盘后，该定时器不再需要恢复；重复或未知 id 的移除为空操作。
                pending_timers.remove(timer_id);
            }
            EventKind::SignalReceived { .. } | EventKind::CancelRequested => {}
            EventKind::RunStarted { .. } => {}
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
        pending_timers: pending_timers.into_values().collect(),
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
                ..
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
