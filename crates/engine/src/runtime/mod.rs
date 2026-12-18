//! 每个 run 的单写者事件循环（对应 `ARCHITECTURE.md` 的 Scheduler）。
//!
//! - **职责**：串行接收外部输入（活动结果、定时器到期、外部信号、取消请求），统一分配 `seq`、
//!   写入 Journal 并刷盘，再驱动 `Workflow::on_event`，最后将产生的命令持久化并派发给
//!   `ActivityExecutor`、定时器或上层回调。
//! - **保存的状态**：循环任务独占持有该 run 的 `Workflow` 实例、`run_id`、日志句柄、定时器调度器
//!   与上下文；持久事实全部以 Journal 为准，内存中的工作流状态与未触发定时器由启动重放从日志重建。
//!   `LoopMsg` 队列只存在于内存，进程崩溃后未处理的消息丢失。
//! - **依赖方向**：依赖 `schema` 的事件与命令类型以及 `journal`、`replay`、`blob`、`activity`；
//!   对外只暴露 `RunHandle` 与启动函数，外部副作用通过 `sink` 回调和执行器派发，
//!   本模块不反向依赖上层调用方。
//! - **顺序不变量**：同一 run 的 `seq` 只由本循环任务分配，事件按 `seq` 严格递增追加；
//!   任何 `ScheduleActivity` 命令在其 `ActivityScheduled` 事件刷盘成功前绝不派发给执行器；
//!   任何定时器都在其 `TimerSet` 事件刷盘成功后才武装，到期后以新的 `TimerFired` 输入事件推进状态机；
//!   `CancelRequested` 只追加事件并交给状态机，不直接终止循环，取消后到达的活动结果仍会写入日志；
//!   大结果、参数、启动输入或信号载荷都先写入 blob store 并刷盘，再写入引用它的事件。
//! - **并发假设**：所有 Journal 写入、`Workflow::on_event` 调用、定时器调度与 `sink` 调用都在单个循环
//!   任务内串行执行；调用方必须保证同一 run 同一时刻只有一个事件循环。定时器等待任务只投递到期消息，
//!   不直接修改状态机，旧任务的过期消息通过 generation 过滤。
//! - **失败与恢复语义**：启动阶段（读取日志、解析 blob、确定性重放）失败直接返回错误且不修改日志；
//!   恢复时先补写日志末尾未落盘的 `pending_commands`（其中 `SetTimer` 会武装定时器），再按剩余延迟
//!   重新武装 `pending_timers`（已被补写命令覆盖的同 id 定时器不重复武装），最后派发已调度未完成的
//!   `pending_activities`；若发现代码漂移（`NonDeterministic`），直接返回错误并保留原日志；
//!   `NonIdempotentWrite` 的未完成步骤恢复时通过 `ActivitySuspended` 通知上层并保持挂起，不写日志，
//!   重启后再次挂起。

mod timer;
mod types;

pub use types::{EngineCommand, RunError, RunInput};

use std::sync::{Arc, Mutex};

use schema::{
    BlobRef, CURRENT_SCHEMA_VERSION, Command, Digest, EventEnvelope, EventId, EventKind,
    IdempotencyKey, RunId, StepId, TimerId, Workflow,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use types::INLINE_RESULT_LIMIT;

use crate::activity::{ActivityContext, ActivityExecutor, ExecuteError, StoredPayload};
use crate::blob::BlobStore;
use crate::journal::Journal;
use crate::replay::{PendingActivity, replay};
use crate::test_hooks::crash_point;
use timer::TimerScheduler;

/// 事件循环队列的消息形态。
///
/// `Input` 对应需要持久的输入：循环在事件及其派生命令全部刷盘并向 `sink`/执行器/定时器派发后，
/// 通过 `ack` 返回处理结果；`Notify` 对应循环内部活动任务的单向通知，不写 Journal、
/// 不等待确认，直接转交 `sink`；`TimerDue` 对应定时器等待任务的到期通知，只在 generation 与当前
/// 登记一致时才作为 `RunInput::TimerFired` 处理。所有消息共用同一个 FIFO 队列，保证事件顺序。
///
/// 崩溃语义：队列内容只在内存中；进程崩溃时未处理的 `Input`、`Notify` 与 `TimerDue` 一并丢失，
/// 已落盘事件由启动重放恢复，未完成活动由 `pending_activities` 重新派发，
/// 未触发的定时器由 `pending_timers` 重新武装。
enum LoopMsg {
    /// 需要落盘并等待确认的输入。
    Input {
        input: RunInput,
        ack: oneshot::Sender<Result<(), RunError>>,
    },
    /// 无需落盘的单向通知；当前仅用于执行器返回 `ExecuteError::Suspended` 时告知上层。
    Notify(EngineCommand),
    /// 定时器到期通知；`generation` 用于过滤被重新登记或注销后遗留的旧任务消息。
    TimerDue { timer_id: TimerId, generation: u64 },
}

/// 事件循环句柄，可克隆并在多个生产者之间共享；所有输入仍由单个循环任务串行处理。
///
/// 生产者并发调用 `send` 时按进入队列的先后顺序串行处理。循环任务因终止命令、恢复派发错误
/// 或任务取消而退出后，队列接收端被释放，后续 `send` 返回 `RunError::Closed`。
#[derive(Clone)]
pub struct RunHandle {
    tx: mpsc::Sender<LoopMsg>,
}

impl RunHandle {
    /// 发送一个外部输入，在该输入事件及其派生命令全部落盘刷盘、并向 `sink`/执行器派发后返回。
    ///
    /// 输入约束：`RunInput` 必须对应已经发生的外部事实，且由调用方保证同一事实不重复提交。
    /// 循环本身不做输入去重：每次进入 `process_input` 的输入都会追加为新事件并交给
    /// `Workflow::on_event`，重复结果是否合法由工作流状态机判定。
    ///
    /// 错误条件：循环已退出或确认通道断开时返回 `RunError::Closed`；`process_input` 失败时
    /// 原样返回其错误（Journal、Blob、BlobRequired、Workflow 等）。返回错误后循环任务继续运行，
    /// 已追加的事件不回滚，日志以实际落盘内容为准。
    ///
    /// 崩溃语义：输入事件已刷盘但在 `ack` 送达前进程崩溃时，调用方无法得知处理是否完成；
    /// 重启后该事件已存在于日志中，由重放消费，调用方不应再重复提交同一完成结果。
    pub async fn send(&self, input: RunInput) -> Result<(), RunError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.tx
            .send(LoopMsg::Input { input, ack: ack_tx })
            .await
            .map_err(|_| RunError::Closed)?;
        ack_rx.await.map_err(|_| RunError::Closed)?
    }
}

/// 启动不带自动执行器的事件循环；`ScheduleActivity` 仅通过回调派发，由调用方手动回传结果，
/// 定时器则由循环内置调度器在到期后自动提交 `RunInput::TimerFired`。
///
/// 输入约束：`journal` 非空且其中事件属于同一个 run；空日志返回 `RunError::Closed`。
/// 调用方必须保证同一 run 同一时刻只有一个循环写该日志。`clock` 用于给新写入的事件生成
/// `ts_ms` 并计算定时器的剩余等待时长，循环本身不读取墙钟。
/// `sink` 在循环任务内同步、串行调用，且每次调用都发生在对应命令事件刷盘成功之后
/// （恢复期已落盘的 `ActivityScheduled` 直接派发，`TimerSet` 同时通知 `sink` 并由循环武装定时器）；
/// 实现不得阻塞等待本循环的 `RunHandle::send` 返回，否则循环无法继续处理后续消息。
///
/// 返回值：`RunHandle` 用于提交输入；`JoinHandle` 在写入终止事件（`RunCompleted` /
/// `RunFailed`）后以 `Ok(())` 结束，恢复期补写命令、派发活动或处理定时器到期事件失败时以
/// `Err(RunError)` 结束。经 `RunHandle::send` 提交的单个输入出错时错误原样返回，不会让循环任务退出。
/// 外部句柄全部释放后循环不会自行结束，因为任务内的 `LoopContext` 仍持有队列发送端。
///
/// 启动阶段（读取日志、解析 blob、确定性重放）同步完成；任何失败直接返回 `Err`，不启动后台任务、
/// 不修改日志。启动后先补写 `pending_commands`（其中 `SetTimer` 会武装定时器），再按剩余延迟重新
/// 武装 `pending_timers`（已过期的立即触发，已被补写命令覆盖的同 id 定时器不重复武装），最后派发
/// `pending_activities`；每条命令事件都先 append 刷盘再调用 `sink`/派发，在任意位置崩溃，
/// 重启后都从日志中已刷盘的前缀重新推导。
pub async fn spawn_run_loop<W, C, F>(
    journal: Journal,
    workflow: W,
    clock: C,
    sink: F,
) -> Result<(RunHandle, JoinHandle<Result<(), RunError>>), RunError>
where
    W: Workflow + Send + 'static,
    C: Fn() -> u64 + Send + Sync + 'static,
    F: FnMut(EngineCommand) + Send + 'static,
{
    spawn_run_loop_inner(journal, workflow, clock, None, sink).await
}

/// 启动接入 `ActivityExecutor` 的事件循环：自动执行已刷盘调度的活动、写入大结果 blob，
/// 并在恢复时挂起非幂等写步骤。
///
/// 与 `spawn_run_loop` 的差异：
/// - 启动重放前先解析 `ActivityCompleted` 事件中的 blob 引用并校验摘要，缺失或损坏返回
///   `RunError::Blob`，日志保持原样；
/// - 每条 `ScheduleActivity` 在事件刷盘后同时交给 `sink` 并派生后台任务执行；活动结果或失败
///   经 `RunHandle::send` 送回为新的 `RunInput`；
/// - 恢复出的 `pending_activities` 若属于 `NonIdempotentWrite` 活动，只通过 `sink` 发送
///   `EngineCommand::ActivitySuspended`，不重新派发执行器，也不写日志；该步骤在日志中保持
///   未完成，每次重启都会再次挂起，直到人工裁决（本模块不提供裁决接口）。
///
/// 循环与执行器共享同一个 `BlobStore`：超过内联阈值的参数与结果都写入该存储，执行器在返回
/// `StoredPayload::Blob` 前已完成 blob 落盘刷盘，循环随后写入引用它的事件。
/// 其余输入约束、错误条件与崩溃语义与 `spawn_run_loop` 相同。
pub async fn spawn_run_loop_with_executor<W, C, F>(
    journal: Journal,
    workflow: W,
    executor: Arc<ActivityExecutor<C>>,
    clock: C,
    sink: F,
) -> Result<(RunHandle, JoinHandle<Result<(), RunError>>), RunError>
where
    W: Workflow + Send + 'static,
    C: Fn() -> u64 + Send + Sync + 'static,
    F: FnMut(EngineCommand) + Send + 'static,
{
    let blobs = executor.blob_store().clone();
    spawn_run_loop_inner(journal, workflow, clock, Some((executor, blobs)), sink).await
}

/// 启动流程的公共实现：完成启动期只读检查后，把事件循环交给后台任务运行。
///
/// 启动期顺序固定：读取已验证前缀 →（有执行器时）把内存事件中的 blob 引用解析为完整字节 →
/// 确定性重放 → 取首事件 `run_id` → 构造上下文与队列。以上步骤只读日志且不修改磁盘，
/// 任一步失败直接返回 `Err`，不留下半启动状态。
async fn spawn_run_loop_inner<W, C, F>(
    journal: Journal,
    workflow: W,
    clock: C,
    executor: Option<(Arc<ActivityExecutor<C>>, BlobStore)>,
    mut sink: F,
) -> Result<(RunHandle, JoinHandle<Result<(), RunError>>), RunError>
where
    W: Workflow + Send + 'static,
    C: Fn() -> u64 + Send + Sync + 'static,
    F: FnMut(EngineCommand) + Send + 'static,
{
    let mut events = journal.read_events()?;
    if let Some((_, blobs)) = &executor {
        // 解析结果只写回内存事件，不修改日志；后续重放与状态机都能读到完整结果字节。
        resolve_event_blobs(&mut events, blobs)?;
    }
    let outcome = replay(workflow, &events)?;
    // 日志首事件确定本循环所属的 run；空日志无法确定 `run_id`，返回 Closed。
    let run_id = events.first().map(|e| e.run_id).ok_or(RunError::Closed)?;
    let mut workflow = outcome.workflow;

    let shared = Arc::new(Mutex::new(journal));
    // 队列容量 64 只用于内存背压：队列满时生产者等待，消息仍由单写者任务串行消费。
    let (tx, mut rx) = mpsc::channel::<LoopMsg>(64);
    let handle = RunHandle { tx };
    // `handle` 克隆进上下文，供派发出的活动任务把结果送回本循环；`blobs` 复用执行器的
    // BlobStore，保证循环写参数 blob 与执行器读参数操作同一存储。
    let ctx = LoopContext {
        run_id,
        journal: shared,
        blobs: executor.as_ref().map(|(_, b)| b.clone()),
        executor: executor.map(|(e, _)| e),
        handle: handle.clone(),
    };

    let mut pending_commands = outcome.pending_commands;
    let pending_timers = outcome.pending_timers;
    let pending_activities = outcome.pending_activities;

    let task = tokio::spawn(async move {
        let mut timers = TimerScheduler::new();
        // 恢复期先补写重放末尾已产生但未落盘的命令（CP1）：每条命令先刷盘再派发；
        // 若产生终止命令，本循环处理完该命令后直接退出。`SetTimer` 在补写时同步武装定时器。
        for cmd in pending_commands.drain(..) {
            if persist_and_dispatch(&ctx, &mut timers, &clock, cmd, &mut sink)? {
                return Ok(());
            }
        }
        // 再武装日志中已设定但未触发的定时器：已过期的立即投递到期消息，未到期的按剩余延迟等待。
        // 若同一 timer_id 刚被 pending_commands 中的 SetTimer 覆盖，则跳过旧日志状态，避免回滚新截止时间。
        let now_ms = clock();
        for timer in pending_timers {
            if !timers.is_armed(timer.timer_id) {
                timers.arm(timer.timer_id, timer.fire_at_ms, now_ms, &ctx.handle.tx);
            }
        }
        // 最后处理已落盘调度但未完成的活动（CP4）：有执行器时按幂等能力自动重发或挂起，
        // 无执行器时交给 sink 由调用方决定如何处理。
        for pending in pending_activities {
            dispatch_pending(&ctx, pending, &mut sink)?;
        }

        // 单写者主循环：所有输入、通知、定时器到期、Journal 写入与 sink 调用都在此任务内串行发生，
        // 因此无需对 Workflow 状态另加锁。
        while let Some(msg) = rx.recv().await {
            match msg {
                // 执行器挂起通知无需落盘，直接交给上层；进程崩溃时通知丢失，
                // 重启后由恢复路径对同一未完成步骤再次挂起。
                LoopMsg::Notify(cmd) => sink(cmd),
                LoopMsg::TimerDue {
                    timer_id,
                    generation,
                } => {
                    // 旧等待任务的过期消息（定时器已被重新登记或注销）直接忽略。
                    if timers.take_due(timer_id, generation) {
                        let result = process_input(
                            &ctx,
                            &mut workflow,
                            &clock,
                            &mut timers,
                            RunInput::TimerFired { timer_id },
                            &mut sink,
                        );
                        match result {
                            Ok(true) => return Ok(()),
                            Ok(false) => {}
                            // 内部到期消息没有 `ack` 通道，处理失败时终止循环并让 JoinHandle 报告错误。
                            Err(err) => return Err(err),
                        }
                    }
                }
                LoopMsg::Input { input, ack } => {
                    // 外部显式送入 TimerFired 时注销同 id 已武装的内部定时器，避免再次触发。
                    if let RunInput::TimerFired { timer_id } = &input {
                        timers.retire(*timer_id);
                    }
                    let result =
                        process_input(&ctx, &mut workflow, &clock, &mut timers, input, &mut sink);
                    let finished = matches!(result, Ok(true));
                    // 先回执再退出，避免调用方在终止事件落盘后仍等待已退出的循环任务。
                    let _ = ack.send(result.map(|_| ()));
                    if finished {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    });

    Ok((handle, task))
}

/// 循环任务内的运行上下文。
///
/// 只在单写者循环任务调用的同步函数之间传递；活动任务只拿到 `executor` 与 `RunHandle`
/// 的克隆，不直接接触 `Workflow` 或 `Journal`。`executor` 与 `blobs` 同时为 `Some` 或
/// 同时为 `None`：无执行器时不接受超过内联阈值的载荷。
struct LoopContext<C> {
    run_id: RunId,
    /// 日志句柄；同步辅助函数只拿到 `&LoopContext`，通过 `Mutex` 获取可变引用。
    /// 获取锁的只有单写者循环任务，不存在锁竞争。
    journal: Arc<Mutex<Journal>>,
    blobs: Option<BlobStore>,
    executor: Option<Arc<ActivityExecutor<C>>>,
    /// 队列发送端的克隆，传递给派发出去的活动任务。
    handle: RunHandle,
}

/// 恢复期派发一个已落盘调度但未完成的活动（对应 CP4、CP5、CP6 恢复路径）。
///
/// - 未配置执行器：直接通过 `sink` 派发，由调用方决定如何执行并回传结果；
/// - 配置执行器且活动为 `NonIdempotentWrite`：无法判断崩溃前是否已提交，只发送
///   `EngineCommand::ActivitySuspended`，不写日志、不重新执行，步骤在日志中保持未完成；
/// - 配置执行器且允许自动重发：派发给 `sink` 并派生执行任务，沿用日志中的
///   `idempotency_key` 与 `attempt`。
///
/// 错误条件：活动名称不在注册表中时 `can_auto_resume` 返回 `ExecuteError::UnknownActivity`，
/// 向上转为 `RunError::Execute`，启动后的后台任务以 `Err` 结束；此时日志未被修改。
fn dispatch_pending<C, F: FnMut(EngineCommand)>(
    ctx: &LoopContext<C>,
    pending: PendingActivity,
    sink: &mut F,
) -> Result<(), RunError>
where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    let engine_cmd = EngineCommand::from_pending(pending);
    if let Some(exec) = &ctx.executor {
        if !exec.can_auto_resume(engine_cmd_activity_name(&engine_cmd))? {
            sink(EngineCommand::ActivitySuspended {
                step_id: engine_cmd_step_id(&engine_cmd),
                attempt: engine_cmd_attempt(&engine_cmd),
                reason: "non-idempotent write recovered with unknown outcome; awaiting manual resolution".to_string(),
            });
            return Ok(());
        }
        sink(engine_cmd.clone());
        spawn_activity_task(exec.clone(), ctx.handle.clone(), ctx.run_id, engine_cmd);
    } else {
        sink(engine_cmd);
    }
    Ok(())
}

/// 处理一条外部输入：落盘输入事件、驱动状态机、落盘并派发状态机产生的命令。
///
/// 返回 `Ok(true)` 表示本次处理写入了终止事件（`RunCompleted` / `RunFailed`），循环应退出；
/// `Ok(false)` 表示循环继续接收消息。
///
/// 写入顺序：先 `append` 输入事件并刷盘，再调用 `Workflow::on_event`，随后逐条
/// `persist_and_dispatch` 命令。`resolved_event` 是交给纯同步状态机的内存副本：与落盘事件
/// 对应同一 `run_id`、`seq` 与事件类型，blob 引用替换为内联字节（`event_id` 重新生成）。
///
/// 失败语义：任意步骤返回错误时不回滚已追加的事件；输入事件若已刷盘，重启重放会再次消费它，
/// 若失败来自状态机本身，重放会重现同一错误。经 `RunHandle::send` 提交的输入出错时错误原样返回，
/// 循环任务本身继续运行；内部定时器到期触发时出错会终止循环任务。
/// 崩溃语义：blob 在事件 append 前写入，append 前崩溃只留下孤儿 blob；追加后的任意崩溃由
/// 已刷盘的输入事件与命令事件恢复，未及落盘的命令在下次重放时进入 `pending_commands`。
fn process_input<W: Workflow, C, F: FnMut(EngineCommand)>(
    ctx: &LoopContext<C>,
    workflow: &mut W,
    clock: &C,
    timers: &mut TimerScheduler,
    input: RunInput,
    sink: &mut F,
) -> Result<bool, RunError>
where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    let run_id = ctx.run_id;
    let journal = &ctx.journal;
    let blobs = ctx.blobs.as_ref();
    // 先取下一个 seq 用于构造事件；在 append 前失败（如 blob 写入失败或摘要不匹配）不会推进日志序号。
    let seq = lock_journal(journal)?.next_seq(run_id);
    // 落盘事件保存 blob 引用；resolved_event 携带完整结果字节，仅在内存中交给纯同步状态机。
    let (event, resolved_event) = match input {
        RunInput::ActivityCompleted {
            step_id,
            attempt,
            result,
        } => {
            let (result_inline, result_ref) = store_payload(blobs, &result)?;
            let result_digest = Digest::of_bytes(&result);
            let persisted = make_event(
                run_id,
                seq,
                clock(),
                EventKind::ActivityCompleted {
                    step_id,
                    attempt,
                    result_digest,
                    result_inline,
                    result_ref,
                },
            );
            let resolved = match (&persisted.kind, &result) {
                (
                    EventKind::ActivityCompleted {
                        result_inline: None,
                        ..
                    },
                    _,
                ) => make_event(
                    run_id,
                    seq,
                    clock(),
                    EventKind::ActivityCompleted {
                        step_id,
                        attempt,
                        result_digest,
                        result_inline: Some(result),
                        result_ref: None,
                    },
                ),
                _ => persisted.clone(),
            };
            (persisted, resolved)
        }
        RunInput::ActivityCompletedBlob {
            step_id,
            attempt,
            result_digest,
            result_ref,
        } => {
            let store = blobs.ok_or(RunError::BlobRequired)?;
            // 先验证 blob 已真实落盘且摘要匹配，再提交引用事件；校验失败不追加任何事件，
            // 日志中不会出现指向缺失或损坏 blob 的引用。
            let bytes = store.get(&result_ref)?;
            if Digest::of_bytes(&bytes) != result_digest {
                return Err(RunError::Blob(crate::blob::BlobError::Corrupt {
                    expected: result_digest,
                    expected_size: bytes.len() as u64,
                    actual: Digest::of_bytes(&bytes),
                    actual_size: bytes.len() as u64,
                }));
            }
            let persisted = make_event(
                run_id,
                seq,
                clock(),
                EventKind::ActivityCompleted {
                    step_id,
                    attempt,
                    result_digest,
                    result_inline: None,
                    result_ref: Some(result_ref),
                },
            );
            let resolved = make_event(
                run_id,
                seq,
                clock(),
                EventKind::ActivityCompleted {
                    step_id,
                    attempt,
                    result_digest,
                    result_inline: Some(bytes),
                    result_ref: None,
                },
            );
            (persisted, resolved)
        }
        RunInput::ActivityFailed {
            step_id,
            attempt,
            error_class,
            retry_at_ms,
        } => {
            let event = make_event(
                run_id,
                seq,
                clock(),
                EventKind::ActivityFailed {
                    step_id,
                    attempt,
                    error_class,
                    retry_at_ms,
                },
            );
            (event.clone(), event)
        }
        RunInput::TimerFired { timer_id } => {
            let event = make_event(run_id, seq, clock(), EventKind::TimerFired { timer_id });
            (event.clone(), event)
        }
        RunInput::Signal { name, payload } => {
            let (payload_inline, payload_ref) = store_payload(blobs, &payload)?;
            let payload_digest = Digest::of_bytes(&payload);
            let persisted = make_event(
                run_id,
                seq,
                clock(),
                EventKind::SignalReceived {
                    name: name.clone(),
                    payload_digest,
                    payload_inline: payload_inline.clone(),
                    payload_ref: payload_ref.clone(),
                },
            );
            // 日志事件只保留 blob 引用；交给状态机的内存副本替换为内联字节，保持 on_event 不访问存储。
            let resolved = match (&persisted.kind, &payload) {
                (
                    EventKind::SignalReceived {
                        payload_inline: None,
                        ..
                    },
                    _,
                ) => make_event(
                    run_id,
                    seq,
                    clock(),
                    EventKind::SignalReceived {
                        name,
                        payload_digest,
                        payload_inline: Some(payload),
                        payload_ref: None,
                    },
                ),
                _ => persisted.clone(),
            };
            (persisted, resolved)
        }
        RunInput::Cancel => {
            let event = make_event(run_id, seq, clock(), EventKind::CancelRequested);
            (event.clone(), event)
        }
    };

    // 输入事件先落盘刷盘，再交给状态机更新内存状态：崩溃在两者之间时，重放会重新消费该事件。
    match &event.kind {
        EventKind::ActivityCompleted {
            result_ref: Some(_),
            ..
        } => crash_point("activity_completed_blob_before_event_append"),
        EventKind::TimerFired { .. } => crash_point("timer_due_before_fired_event_append"),
        _ => {}
    }
    lock_journal(journal)?.append(&event)?;
    match &event.kind {
        EventKind::ActivityCompleted { .. } => {
            crash_point("activity_completed_event_after_append");
        }
        EventKind::TimerFired { .. } => crash_point("timer_fired_event_after_append"),
        _ => {}
    }
    let commands = workflow.on_event(&resolved_event)?;

    // 命令按状态机返回顺序逐条落盘并派发；中途崩溃时，已落盘的命令在重放时与历史匹配，
    // 未落盘的剩余命令进入 `pending_commands` 由下次启动补写。
    for cmd in commands {
        if persist_and_dispatch(ctx, timers, clock, cmd, sink)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// 将状态机命令转换为事件并持久化，刷盘成功后派发 `EngineCommand`。
///
/// 返回 `true` 表示写入的是终止事件（`RunCompleted` / `RunFailed`），调用方应停止循环。
///
/// 顺序约束：`ScheduleActivity` 的大参数先写入 blob store 并刷盘，然后 append 事件并刷盘，
/// 最后才调用 `sink` 与派生执行任务；`SetTimer`、`CompleteRun`、`FailRun` 通过
/// `command_to_simple_event` 构造事件。`SetTimer` 在事件刷盘并通知 `sink` 后武装定时器，
/// 剩余等待时长按武装时刻的 `clock` 计算，避免把刷盘耗时计入等待时间；同一 `timer_id`
/// 重复设定会取消旧的等待任务。
/// 崩溃语义：append 成功前崩溃时命令未留下任何日志，重启重放由状态机重新产生该命令；
/// append 成功后、`sink`/执行器派发前崩溃时：`ActivityScheduled` 已持久化，重启后作为
/// `pending_activities` 重新派发（非幂等写挂起）；`SetTimer` 已持久化，重启后由
/// `pending_timers` 重新武装；`CompleteRun`/`FailRun` 的终止事件在循环退出前已刷盘。
fn persist_and_dispatch<C, F: FnMut(EngineCommand)>(
    ctx: &LoopContext<C>,
    timers: &mut TimerScheduler,
    clock: &C,
    cmd: Command,
    sink: &mut F,
) -> Result<bool, RunError>
where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    let run_id = ctx.run_id;
    let journal = &ctx.journal;
    let blobs = ctx.blobs.as_ref();
    let ts_ms = clock();
    // 命令事件的 seq 由单写者循环独占分配，构造失败（如大参数 blob 写入失败）不会推进序号。
    let seq = lock_journal(journal)?.next_seq(run_id);
    let (event, engine_cmd, terminal) = match cmd {
        Command::ScheduleActivity {
            step_id,
            name,
            params,
            timeout_ms,
            max_attempts,
        } => {
            let (params_inline, params_ref) = store_payload(blobs, &params)?;
            if params_ref.is_some() {
                crash_point("params_blob_before_schedule_event_append");
            }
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
                        params_inline: params_inline.clone(),
                        params_ref: params_ref.clone(),
                        idempotency_key: idempotency_key.clone(),
                        timeout_ms,
                        max_attempts,
                    },
                ),
                EngineCommand::ScheduleActivity {
                    step_id,
                    name,
                    params_digest,
                    params_inline,
                    params_ref,
                    idempotency_key,
                    timeout_ms,
                    max_attempts,
                    attempt: 1,
                },
                false,
            )
        }
        other => command_to_simple_event(run_id, seq, ts_ms, other),
    };

    match &event.kind {
        EventKind::ActivityScheduled { .. } => crash_point("schedule_event_before_append"),
        EventKind::RunCompleted { .. } => crash_point("completion_event_before_append"),
        _ => {}
    }
    let mut guard = lock_journal(journal)?;
    guard.append(&event)?;
    drop(guard);
    if matches!(event.kind, EventKind::ActivityScheduled { .. }) {
        crash_point("schedule_event_after_append_before_dispatch");
    }

    // 关键顺序：`append` 内部已同步刷盘；刷盘成功后才调用 `sink`、武装定时器并派生执行任务，
    // 保证外部副作用与定时等待一定有已落盘的意图事件可查。
    sink(engine_cmd.clone());
    if let EngineCommand::SetTimer {
        timer_id,
        fire_at_ms,
    } = &engine_cmd
    {
        crash_point("timer_set_after_append_before_arm");
        timers.arm(*timer_id, *fire_at_ms, clock(), &ctx.handle.tx);
    }
    if let Some(exec) = &ctx.executor {
        spawn_activity_task(exec.clone(), ctx.handle.clone(), run_id, engine_cmd);
    }
    Ok(terminal)
}

/// 按内联阈值把载荷编码为 `(inline, blob_ref)` 二选一的形态。
///
/// `payload.len() <= INLINE_RESULT_LIMIT` 时内联返回；超过阈值时要求配置 blob store，
/// 先通过 `BlobStore::put` 完成落盘刷盘再返回引用，未配置则返回 `RunError::BlobRequired`。
/// 崩溃语义：blob 写入成功而引用事件尚未写入时崩溃只留下孤儿 blob，恢复不依赖它；
/// 相同内容摘要相同，`put` 幂等复用已有文件。
fn store_payload(
    blobs: Option<&BlobStore>,
    payload: &[u8],
) -> Result<(Option<Vec<u8>>, Option<BlobRef>), RunError> {
    if payload.len() <= INLINE_RESULT_LIMIT {
        Ok((Some(payload.to_vec()), None))
    } else {
        let store = blobs.ok_or(RunError::BlobRequired)?;
        Ok((None, Some(store.put(payload)?)))
    }
}

/// 在重放前把日志事件中的大载荷 blob 引用解析为内联字节（仅修改内存中的事件副本）。
///
/// 处理 `RunStarted` 的 `input_ref`、`ActivityCompleted` 的 `result_ref`、`SignalReceived` 的
/// `payload_ref`：`BlobStore::get` 校验字节数与引用摘要后，再比对事件中的摘要字段；任何不一致
/// 返回 `RunError::Blob`，启动随之中止，磁盘上的日志保持不变。`ActivityScheduled` 的
/// `params_ref` 保留引用，由执行器或上层在派发时读取。
/// 崩溃语义：本函数只读，不产生新的持久状态，重复调用结果一致。
pub(crate) fn resolve_event_blobs(
    events: &mut [EventEnvelope],
    blobs: &BlobStore,
) -> Result<(), RunError> {
    for event in events {
        match &mut event.kind {
            EventKind::ActivityCompleted {
                result_inline,
                result_ref: Some(blob_ref),
                result_digest,
                ..
            } => {
                let blob_ref = blob_ref.clone();
                let bytes = blobs.get(&blob_ref)?;
                if Digest::of_bytes(&bytes) != *result_digest {
                    return Err(RunError::Blob(crate::blob::BlobError::Corrupt {
                        expected: *result_digest,
                        expected_size: blob_ref.size,
                        actual: Digest::of_bytes(&bytes),
                        actual_size: bytes.len() as u64,
                    }));
                }
                *result_inline = Some(bytes);
            }
            EventKind::RunStarted {
                input_inline,
                input_ref: Some(blob_ref),
                input_digest,
                ..
            } => {
                let blob_ref = blob_ref.clone();
                let bytes = blobs.get(&blob_ref)?;
                if Digest::of_bytes(&bytes) != *input_digest {
                    return Err(RunError::Blob(crate::blob::BlobError::Corrupt {
                        expected: *input_digest,
                        expected_size: blob_ref.size,
                        actual: Digest::of_bytes(&bytes),
                        actual_size: bytes.len() as u64,
                    }));
                }
                *input_inline = Some(bytes);
            }
            EventKind::SignalReceived {
                payload_inline,
                payload_ref: Some(blob_ref),
                payload_digest,
                ..
            } => {
                let blob_ref = blob_ref.clone();
                let bytes = blobs.get(&blob_ref)?;
                if Digest::of_bytes(&bytes) != *payload_digest {
                    return Err(RunError::Blob(crate::blob::BlobError::Corrupt {
                        expected: *payload_digest,
                        expected_size: blob_ref.size,
                        actual: Digest::of_bytes(&bytes),
                        actual_size: bytes.len() as u64,
                    }));
                }
                *payload_inline = Some(bytes);
            }
            _ => {}
        }
    }
    Ok(())
}

/// 为一个已刷盘的 `ScheduleActivity` 命令派生后台执行任务。
///
/// 调用方只会传入 `ScheduleActivity`；其他变体直接返回，不派发任务。执行任务与循环解耦：
/// 不保存 `JoinHandle`，循环退出或崩溃时不会被显式取消，任务结果通过 `RunHandle::send`
/// 或 `LoopMsg::Notify` 送回单写者循环。
///
/// 送回规则：
/// - `Inline` 结果 → `RunInput::ActivityCompleted`，小结果由循环内联写入事件；
/// - `Blob` 结果 → `RunInput::ActivityCompletedBlob`，blob 在 `execute` 返回前已由执行器刷盘；
/// - `Failed` → `RunInput::ActivityFailed`（`retry_at_ms` 为空；重试已在执行器内部按幂等能力完成）；
/// - `Suspended` → `LoopMsg::Notify(ActivitySuspended)`，不写日志、无确认；
/// - 其他错误（`UnknownActivity` / `Blob`）当前被忽略，活动在日志中保持未完成。
///
/// 崩溃语义：结果事件刷盘前崩溃，或循环已退出导致送回失败（发送错误被忽略）时，结果只存在于
/// 内存并丢失；日志中的 `ActivityScheduled` 仍为未完成状态，重启后按 `dispatch_pending`
/// 的规则重发或挂起。
fn spawn_activity_task<C>(
    executor: Arc<ActivityExecutor<C>>,
    handle: RunHandle,
    run_id: RunId,
    cmd: EngineCommand,
) where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    let (step_id, attempt, idempotency_key, timeout_ms) = match &cmd {
        EngineCommand::ScheduleActivity {
            step_id,
            attempt,
            idempotency_key,
            timeout_ms,
            ..
        } => (*step_id, *attempt, idempotency_key.clone(), *timeout_ms),
        _ => return,
    };
    let ctx = ActivityContext {
        run_id,
        step_id,
        attempt,
        idempotency_key,
        timeout_ms,
    };
    tokio::spawn(async move {
        match executor.execute(cmd, ctx).await {
            Ok(StoredPayload::Inline(bytes)) => {
                let _ = handle
                    .send(RunInput::ActivityCompleted {
                        step_id,
                        attempt,
                        result: bytes,
                    })
                    .await;
            }
            Ok(StoredPayload::Blob(result_ref)) => {
                let _ = handle
                    .send(RunInput::ActivityCompletedBlob {
                        step_id,
                        attempt,
                        result_digest: result_ref.digest,
                        result_ref,
                    })
                    .await;
            }
            Err(ExecuteError::Failed(err)) => {
                let _ = handle
                    .send(RunInput::ActivityFailed {
                        step_id,
                        attempt,
                        error_class: err.error_class(),
                        retry_at_ms: None,
                    })
                    .await;
            }
            Err(ExecuteError::Suspended(err)) => {
                let _ = handle
                    .tx
                    .send(LoopMsg::Notify(EngineCommand::ActivitySuspended {
                        step_id,
                        attempt,
                        reason: err.to_string(),
                    }))
                    .await;
            }
            Err(_) => {
                // 未知活动或 blob 错误不产生事件：循环收不到该结果，步骤保持未完成，
                // 下次恢复派发时会再次触发同样的错误。
            }
        }
    });
}

// 以下访问器只供 `dispatch_pending` 使用：入参来自 `EngineCommand::from_pending`，
// 必为 `ScheduleActivity` 变体，其他变体走 `unreachable!`。
fn engine_cmd_activity_name(cmd: &EngineCommand) -> &str {
    match cmd {
        EngineCommand::ScheduleActivity { name, .. } => name,
        _ => unreachable!(),
    }
}

fn engine_cmd_step_id(cmd: &EngineCommand) -> StepId {
    match cmd {
        EngineCommand::ScheduleActivity { step_id, .. } => *step_id,
        _ => unreachable!(),
    }
}

fn engine_cmd_attempt(cmd: &EngineCommand) -> u32 {
    match cmd {
        EngineCommand::ScheduleActivity { attempt, .. } => *attempt,
        _ => unreachable!(),
    }
}

/// 把非 `ScheduleActivity` 命令转换为对应命令事件与 `EngineCommand`，并返回是否为终止命令。
///
/// - `SetTimer` 写入 `TimerSet`，非终止；等待任务由 `persist_and_dispatch` 在刷盘后武装；
/// - `CompleteRun` 写入只含 `result_digest` 的 `RunCompleted`，`EngineCommand::CompleteRun`
///   携带完整结果字节交给 `sink`，终止；
/// - `FailRun` 写入 `RunFailed` 并携带 `error_class`，终止。
///
/// `ScheduleActivity` 需要先写入大参数 blob 并派生幂等键，由 `persist_and_dispatch` 单独处理，
/// 因此这里走 `unreachable!`。
///
/// 崩溃语义：函数只构建内存值，调用方先刷盘事件再调用 `sink`。`RunCompleted` 只保存结果摘要，
/// 结果字节通过 `EngineCommand::CompleteRun` 仅在本次运行中交给 `sink`；终止事件刷盘后重启重放
/// 不会再补写该终止命令。
fn command_to_simple_event(
    run_id: RunId,
    seq: u64,
    ts_ms: u64,
    cmd: Command,
) -> (EventEnvelope, EngineCommand, bool) {
    match cmd {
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
        Command::ScheduleActivity { .. } => unreachable!(),
    }
}

/// 构造事件信封：`event_id` 每次重新生成，`seq` 由单写者循环分配，`ts_ms` 来自注入时钟。
///
/// 信封写入 Journal 后不可修改；`ts_ms` 只用于展示与定时器，不参与重放排序。
fn make_event(run_id: RunId, seq: u64, ts_ms: u64, kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq,
        ts_ms,
        schema_version: CURRENT_SCHEMA_VERSION,
        kind,
    }
}

/// 获取日志锁；互斥锁中毒（持锁期间发生 panic）时映射为 `RunError::Closed`，
/// 避免在日志状态可能不一致时继续写入。
fn lock_journal(
    journal: &Arc<Mutex<Journal>>,
) -> Result<std::sync::MutexGuard<'_, Journal>, RunError> {
    journal.lock().map_err(|_| RunError::Closed)
}
