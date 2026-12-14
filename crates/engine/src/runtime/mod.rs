//! 每个 run 的单写者事件循环（对应 `ARCHITECTURE.md` 的 Scheduler）。
//!
//! - **职责**：串行接收外部输入，统一分配 `seq`、写入 Journal 并刷盘，再驱动 `Workflow::on_event`，
//!   最后将产生的命令持久化并派发。
//! - **顺序不变量**：任何 `ScheduleActivity` 命令在其 `ActivityScheduled` 事件刷盘成功前绝不派发给执行器；
//!   输入事件同样先落盘刷盘，再更新内存状态。
//! - **恢复语义**：启动时先执行确定性重放；若发现代码漂移（`NonDeterministic`），直接返回错误并保留原日志。

mod types;

pub use types::{EngineCommand, RunError, RunInput};

use std::sync::{Arc, Mutex};

use schema::{Command, Digest, EventEnvelope, EventId, EventKind, IdempotencyKey, RunId, Workflow};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use types::INLINE_RESULT_LIMIT;

use crate::journal::Journal;
use crate::replay::replay;

struct LoopMsg {
    input: RunInput,
    ack: oneshot::Sender<Result<(), RunError>>,
}

/// 事件循环句柄，可克隆并在多个生产者之间共享；所有输入仍由单个循环任务串行处理。
#[derive(Clone)]
pub struct RunHandle {
    tx: mpsc::Sender<LoopMsg>,
}

impl RunHandle {
    /// 发送一个外部输入，并在该输入及其派生命令全部落盘刷盘后返回。
    pub async fn send(&self, input: RunInput) -> Result<(), RunError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.tx
            .send(LoopMsg { input, ack: ack_tx })
            .await
            .map_err(|_| RunError::Closed)?;
        ack_rx.await.map_err(|_| RunError::Closed)?
    }
}

/// 启动单写者事件循环。
///
/// 启动阶段同步完成日志读取与确定性重放；若重放失败（含 `NonDeterministic`），不启动后台任务、不修改日志。
/// 返回的 `JoinHandle` 在运行结束（写入 `RunCompleted` / `RunFailed`）或所有句柄关闭后结束。
pub async fn spawn_run_loop<W, C, F>(
    journal: Journal,
    workflow: W,
    clock: C,
    mut sink: F,
) -> Result<(RunHandle, JoinHandle<Result<(), RunError>>), RunError>
where
    W: Workflow + Send + 'static,
    C: Fn() -> u64 + Send + 'static,
    F: FnMut(EngineCommand) + Send + 'static,
{
    let events = journal.read_events()?;
    let outcome = replay(workflow, &events)?;
    let run_id = events.first().map(|e| e.run_id).ok_or(RunError::Closed)?;
    let mut workflow = outcome.workflow;

    let shared = Arc::new(Mutex::new(journal));
    let (tx, mut rx) = mpsc::channel::<LoopMsg>(64);

    let mut pending_commands = outcome.pending_commands;
    let pending_activities = outcome.pending_activities;
    let journal_for_task = shared.clone();

    let task = tokio::spawn(async move {
        for cmd in pending_commands.drain(..) {
            if persist_and_dispatch(&journal_for_task, run_id, clock(), cmd, &mut sink)? {
                return Ok(());
            }
        }
        for pending in pending_activities {
            sink(EngineCommand::from_pending(pending));
        }

        while let Some(msg) = rx.recv().await {
            let result = process_input(
                &journal_for_task,
                run_id,
                &mut workflow,
                &clock,
                msg.input,
                &mut sink,
            );
            let finished = matches!(result, Ok(true));
            let _ = msg.ack.send(result.map(|_| ()));
            if finished {
                return Ok(());
            }
        }
        Ok(())
    });

    Ok((RunHandle { tx }, task))
}

fn process_input<W: Workflow, C: Fn() -> u64, F: FnMut(EngineCommand)>(
    journal: &Arc<Mutex<Journal>>,
    run_id: RunId,
    workflow: &mut W,
    clock: &C,
    input: RunInput,
    sink: &mut F,
) -> Result<bool, RunError> {
    let seq = lock_journal(journal)?.next_seq(run_id);
    let event = match input {
        RunInput::ActivityCompleted {
            step_id,
            attempt,
            result,
        } => {
            if result.len() > INLINE_RESULT_LIMIT {
                return Err(RunError::BlobRequired);
            }
            make_event(
                run_id,
                seq,
                clock(),
                EventKind::ActivityCompleted {
                    step_id,
                    attempt,
                    result_digest: Digest::of_bytes(&result),
                    result_inline: Some(result),
                    result_ref: None,
                },
            )
        }
        RunInput::ActivityFailed {
            step_id,
            attempt,
            error_class,
            retry_at_ms,
        } => make_event(
            run_id,
            seq,
            clock(),
            EventKind::ActivityFailed {
                step_id,
                attempt,
                error_class,
                retry_at_ms,
            },
        ),
        RunInput::TimerFired { timer_id } => {
            make_event(run_id, seq, clock(), EventKind::TimerFired { timer_id })
        }
    };

    // 输入事件先落盘刷盘，再交给状态机更新内存状态。
    lock_journal(journal)?.append(&event)?;
    let commands = workflow.on_event(&event)?;

    for cmd in commands {
        if persist_and_dispatch(journal, run_id, clock(), cmd, sink)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn persist_and_dispatch<F: FnMut(EngineCommand)>(
    journal: &Arc<Mutex<Journal>>,
    run_id: RunId,
    ts_ms: u64,
    cmd: Command,
    sink: &mut F,
) -> Result<bool, RunError> {
    let mut guard = lock_journal(journal)?;
    let seq = guard.next_seq(run_id);
    let (event, engine_cmd, terminal) = command_to_event(run_id, seq, ts_ms, cmd);
    guard.append(&event)?;
    drop(guard);

    // 关键顺序：命令事件刷盘成功后才派发，保证外部副作用一定有意图日志可查。
    sink(engine_cmd);
    Ok(terminal)
}

fn command_to_event(
    run_id: RunId,
    seq: u64,
    ts_ms: u64,
    cmd: Command,
) -> (EventEnvelope, EngineCommand, bool) {
    match cmd {
        Command::ScheduleActivity {
            step_id,
            name,
            params,
            timeout_ms,
            max_attempts,
        } => {
            let params_digest = Digest::of_bytes(&params);
            let idempotency_key = IdempotencyKey::derive(run_id, step_id).to_string();
            (
                make_event(
                    run_id,
                    seq,
                    ts_ms,
                    EventKind::ActivityScheduled {
                        step_id,
                        name: name.clone(),
                        params_digest,
                        idempotency_key: idempotency_key.clone(),
                        timeout_ms,
                        max_attempts,
                    },
                ),
                EngineCommand::ScheduleActivity {
                    step_id,
                    name,
                    params_digest,
                    idempotency_key,
                    timeout_ms,
                    max_attempts,
                    attempt: 1,
                },
                false,
            )
        }
        Command::SetTimer {
            timer_id,
            fire_at_ms,
        } => (
            make_event(
                run_id,
                seq,
                ts_ms,
                EventKind::TimerSet {
                    timer_id,
                    fire_at_ms,
                },
            ),
            EngineCommand::SetTimer {
                timer_id,
                fire_at_ms,
            },
            false,
        ),
        Command::CompleteRun { result } => {
            let result_digest = Digest::of_bytes(&result);
            (
                make_event(
                    run_id,
                    seq,
                    ts_ms,
                    EventKind::RunCompleted { result_digest },
                ),
                EngineCommand::CompleteRun { result },
                true,
            )
        }
        Command::FailRun { error_class } => (
            make_event(run_id, seq, ts_ms, EventKind::RunFailed { error_class }),
            EngineCommand::FailRun { error_class },
            true,
        ),
    }
}

fn make_event(run_id: RunId, seq: u64, ts_ms: u64, kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq,
        ts_ms,
        schema_version: 1,
        kind,
    }
}

fn lock_journal(
    journal: &Arc<Mutex<Journal>>,
) -> Result<std::sync::MutexGuard<'_, Journal>, RunError> {
    journal.lock().map_err(|_| RunError::Closed)
}
