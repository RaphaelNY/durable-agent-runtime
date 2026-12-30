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
//! - **持久性模式**：默认 `Durability::Durable` 逐事件 fsync 并立即处理回执；`Durability::GroupCommit`
//!   由 `spawn_run_loop_with_durability` 开启单写者微批合并：整批先在内存推进状态机构造事件序列，
//!   一次 `append_batch` fsync 成功后才统一派发副作用并确认各输入。批次 fsync 失败时不部分 ack，
//!   向整批未确认输入返回错误并终止循环任务（内存状态可能已推进，交由重启重放从已验证前缀恢复）。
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
use std::time::Instant;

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
pub use crate::journal::{Durability, GroupCommitConfig};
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
    spawn_run_loop_inner(journal, workflow, clock, None, Durability::Durable, sink).await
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
    spawn_run_loop_inner(
        journal,
        workflow,
        clock,
        Some((executor, blobs)),
        Durability::Durable,
        sink,
    )
    .await
}

/// 按指定持久性模式启动事件循环，可选择是否接入自动活动执行器。
///
/// `Durability::Durable` 下行为与 `spawn_run_loop` / `spawn_run_loop_with_executor` 完全一致：
/// 输入事件与其每条命令事件各自单独刷盘，刷盘成功后才调用 `Workflow::on_event` 或派发对应命令。
///
/// `Durability::GroupCommit(config)` 下启用单写者微批：
/// - 首条外部输入到达后，在 `config.max_delay` 窗口内合并最多 `config.max_batch_size` 条队列中
///   已就绪的外部输入，并把每条输入事件与其 `on_event` 产生的命令事件按
///   `[输入1, 命令..., 输入2, 命令...]` 顺序合并为一批，一次 `write_all` + 一次 fsync 落盘；
/// - 状态机在批次 fsync 前先在内存中按序推进以构造整批事件；fsync 成功后统一按序调用 `sink`、
///   武装定时器、派发活动任务，最后逐条确认（`RunHandle::send` 返回 `Ok`）；
///   任何 `ScheduleActivity` 在其所在批次 fsync 成功前绝不派发；
/// - 若准备某条输入的事件时 blob 写入/校验失败：该输入不写任何事件，直接向它自己的 `ack`
///   返回错误（与 Durable 路径输入落盘前失败一致），同批其余输入不受影响继续提交；
/// - 若整批 `append_batch` 写入或 fsync 失败：向批内全部未确认输入发送同一类别的 Journal 错误
///   （不部分 ack），并终止循环任务（`JoinHandle` 返回该 `Err`）。这是必须的：状态机内存状态
///   已随整批推进，只有丢弃内存循环并在重启后从已验证日志前缀重放，才能保证内存与日志一致；
/// - 同批中某个 `on_event` 返回业务 `WorkflowError` 时，该输入事件仍随批次写入（保持序号连续），
///   该输入收到 `Err(RunError::Workflow)`，其余输入正常确认；若整批含终止命令（`CompleteRun`/`FailRun`），
///   终止事件落盘即停止状态机推进，批内排在终止输入之后的输入不写入日志并收到 `RunError::Closed`；
/// - 非 `Input` 消息（`TimerDue`、`Notify`）不插入本批中间，暂存到批次完成并确认后再处理，
///   保持队列接收顺序；`TimerDue` 自身在 GroupCommit 下也走 `append_batch` 一次刷盘。
///
/// `executor` 为 `None` 时不自动执行活动（`ScheduleActivity` 仅交给 `sink`），其余契约相同。
/// 启动期顺序固定：读取已验证前缀 →（有执行器时）解析 blob 引用到内存副本 → 确定性重放 →
/// 取首事件 `run_id` → 构造上下文与队列。以上步骤只读日志且不修改磁盘，失败直接返回 `Err`
/// 且不启动后台任务。启动后先补写 `pending_commands`（逐条 append 刷盘），再武装 `pending_timers`，
/// 最后按规则派发 `pending_activities`。
pub async fn spawn_run_loop_with_durability<W, C, F>(
    journal: Journal,
    workflow: W,
    executor: Option<Arc<ActivityExecutor<C>>>,
    durability: Durability,
    clock: C,
    sink: F,
) -> Result<(RunHandle, JoinHandle<Result<(), RunError>>), RunError>
where
    W: Workflow + Send + 'static,
    C: Fn() -> u64 + Send + Sync + 'static,
    F: FnMut(EngineCommand) + Send + 'static,
{
    let executor = executor.map(|e| {
        let blobs = e.blob_store().clone();
        (e, blobs)
    });
    spawn_run_loop_inner(journal, workflow, clock, executor, durability, sink).await
}

/// 启动流程的内部公共实现：完成启动期只读检查后，把事件循环交给后台任务运行。
async fn spawn_run_loop_inner<W, C, F>(
    journal: Journal,
    workflow: W,
    clock: C,
    executor: Option<(Arc<ActivityExecutor<C>>, BlobStore)>,
    durability: Durability,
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
        // 因此无需对 Workflow 状态另加锁。`deferred` 暂存微批收集中遇到的首条非 Input 消息，保证 FIFO 顺序。
        let mut deferred: Option<LoopMsg> = None;
        loop {
            let msg = match deferred.take() {
                Some(m) => Some(m),
                None => rx.recv().await,
            };
            let Some(msg) = msg else {
                break;
            };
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
                        let input = RunInput::TimerFired { timer_id };
                        let result = match &durability {
                            Durability::Durable => process_input(
                                &ctx,
                                &mut workflow,
                                &clock,
                                &mut timers,
                                input,
                                &mut sink,
                            ),
                            Durability::GroupCommit(_) => {
                                let batch = vec![BatchItem { input, ack: None }];
                                process_batch(
                                    &ctx,
                                    &mut workflow,
                                    &clock,
                                    &mut timers,
                                    batch,
                                    &mut sink,
                                )
                            }
                        };
                        match result {
                            Ok(true) => return Ok(()),
                            Ok(false) => {}
                            // 内部到期消息没有 `ack` 通道，处理失败时终止循环并让 JoinHandle 报告错误。
                            Err(err) => return Err(err),
                        }
                    }
                }
                LoopMsg::Input { input, ack } => match &durability {
                    Durability::Durable => {
                        // 外部显式送入 TimerFired 时注销同 id 已武装的内部定时器，避免再次触发。
                        if let RunInput::TimerFired { timer_id } = &input {
                            timers.retire(*timer_id);
                        }
                        let result = process_input(
                            &ctx,
                            &mut workflow,
                            &clock,
                            &mut timers,
                            input,
                            &mut sink,
                        );
                        let finished = matches!(result, Ok(true));
                        // 先回执再退出，避免调用方在终止事件落盘后仍等待已退出的循环任务。
                        let _ = ack.send(result.map(|_| ()));
                        if finished {
                            return Ok(());
                        }
                    }
                    Durability::GroupCommit(config) => {
                        let mut batch = vec![BatchItem {
                            input,
                            ack: Some(ack),
                        }];
                        collect_micro_batch(&mut rx, &mut batch, *config, &mut deferred).await;
                        match process_batch(
                            &ctx,
                            &mut workflow,
                            &clock,
                            &mut timers,
                            batch,
                            &mut sink,
                        ) {
                            Ok(true) => return Ok(()),
                            Ok(false) => {}
                            // 批次 fsync 失败或内部输入状态机失败：内存状态可能已领先磁盘，
                            // 必须终止循环让重启重放接管，绝不能带着分叉的内存状态继续跑。
                            Err(err) => return Err(err),
                        }
                    }
                },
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
    let (event, resolved_event) = build_input_event(blobs, clock, run_id, seq, input)?;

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

/// 构造一个 `RunInput` 对应的 `(落盘事件, 内存解析后事件)` 二元组。
///
/// 本函数只写 blob store 与分配内存对象，不追加 Journal、不修改工作流状态：
/// 因此若大载荷 blob 写入或校验失败，Journal 不会留下任何部分写入的事件，序号也不会被占用。
/// `seq` 由调用方按目标写入顺序分配；返回后调用方必须保证该 `seq` 最终被消费或整个批次一起失败。
fn build_input_event<C>(
    blobs: Option<&BlobStore>,
    clock: &C,
    run_id: RunId,
    seq: u64,
    input: RunInput,
) -> Result<(EventEnvelope, EventEnvelope), RunError>
where
    C: Fn() -> u64,
{
    // 落盘事件保存 blob 引用；resolved_event 携带完整结果字节，仅在内存中交给纯同步状态机。
    let pair = match input {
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

    Ok(pair)
}

/// 把状态机命令转换为 `(落盘事件, EngineCommand, 是否终止)`，大参数 blob 先落盘刷盘。
///
/// 本函数不追加 Journal；调用方负责保证返回事件随后落盘刷盘（单条或随批），并在刷盘成功后
/// 调用 `dispatch_persisted_cmd` 派发副作用。`params_blob_before_schedule_event_append` 崩溃钩子
/// 位于参数 blob 刷盘之后、调用方 `append`/`append_batch` 之前。
fn build_command_event<C>(
    blobs: Option<&BlobStore>,
    clock: &C,
    run_id: RunId,
    seq: u64,
    cmd: Command,
) -> Result<(EventEnvelope, EngineCommand, bool), RunError>
where
    C: Fn() -> u64,
{
    let ts_ms = clock();
    let result = match cmd {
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
    Ok(result)
}

/// 事件已刷盘后的统一副作用派发：调用 `sink`、武装定时器、派生活动执行任务。
///
/// 调用前必须确保对应事件已经完成 fsync；本函数内部的崩溃钩子位置与逐条路径一致：
/// `schedule_event_after_append_before_dispatch` 在 `sink` 与活动派发前触发，
/// `timer_set_after_append_before_arm` 在 `sink` 通知后、武装定时器前触发。
fn dispatch_persisted_cmd<C, F: FnMut(EngineCommand)>(
    ctx: &LoopContext<C>,
    timers: &mut TimerScheduler,
    clock: &C,
    engine_cmd: EngineCommand,
    sink: &mut F,
) where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    if matches!(engine_cmd, EngineCommand::ScheduleActivity { .. }) {
        crash_point("schedule_event_after_append_before_dispatch");
    }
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
        spawn_activity_task(exec.clone(), ctx.handle.clone(), ctx.run_id, engine_cmd);
    }
}

/// 将状态机命令转换为事件并持久化，刷盘成功后派发 `EngineCommand`。
///
/// 返回 `true` 表示写入的是终止事件（`RunCompleted` / `RunFailed`），调用方应停止循环。
///
/// 顺序约束：`ScheduleActivity` 的大参数先写入 blob store 并刷盘，然后 append 事件并刷盘，
/// 最后才调用 `sink` 与派生执行任务；`SetTimer` 在事件刷盘并通知 `sink` 后武装定时器，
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
    let seq = lock_journal(&ctx.journal)?.next_seq(ctx.run_id);
    let (event, engine_cmd, terminal) =
        build_command_event(ctx.blobs.as_ref(), clock, ctx.run_id, seq, cmd)?;

    match &event.kind {
        EventKind::ActivityScheduled { .. } => crash_point("schedule_event_before_append"),
        EventKind::RunCompleted { .. } => crash_point("completion_event_before_append"),
        _ => {}
    }
    lock_journal(&ctx.journal)?.append(&event)?;
    // 关键顺序：`append` 内部已同步刷盘；刷盘成功后才调用 `sink`、武装定时器并派生执行任务，
    // 保证外部副作用与定时等待一定有已落盘的意图事件可查。
    dispatch_persisted_cmd(ctx, timers, clock, engine_cmd, sink);
    Ok(terminal)
}

/// GroupCommit 主循环中的一条待批处理消息；`ack` 为 `None` 表示循环内部的 `TimerDue` 输入。
struct BatchItem {
    input: RunInput,
    ack: Option<oneshot::Sender<Result<(), RunError>>>,
}

/// 在 `max_delay` 时间窗口内从队列收集已就绪的外部输入，凑满 `max_batch_size` 立即返回。
///
/// 遇到首条非 `Input` 消息（`TimerDue` / `Notify`）时停止收集并把它存入 `deferred`，由主循环在
/// 本批提交确认后优先处理，保证消息严格按队列接收顺序处理。背压由 `mpsc` 有界队列（容量 64）承担：
/// 批次未刷盘期间生产者继续入队到容量上限后等待，内存队列不会无界增长。
async fn collect_micro_batch(
    rx: &mut mpsc::Receiver<LoopMsg>,
    batch: &mut Vec<BatchItem>,
    config: GroupCommitConfig,
    deferred: &mut Option<LoopMsg>,
) {
    let deadline = Instant::now() + config.max_delay;
    while batch.len() < config.max_batch_size.get() {
        match rx.try_recv() {
            Ok(LoopMsg::Input { input, ack }) => batch.push(BatchItem {
                input,
                ack: Some(ack),
            }),
            Ok(other) => {
                *deferred = Some(other);
                break;
            }
            Err(mpsc::error::TryRecvError::Disconnected) => break,
            Err(mpsc::error::TryRecvError::Empty) => {
                if config.max_delay.is_zero() {
                    break;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, rx.recv()).await {
                    Ok(Some(LoopMsg::Input { input, ack })) => batch.push(BatchItem {
                        input,
                        ack: Some(ack),
                    }),
                    Ok(Some(other)) => {
                        *deferred = Some(other);
                        break;
                    }
                    // 队列关闭（循环上下文持有发送端，正常只在关闭边缘出现）或窗口到期都直接收尾本批。
                    Ok(None) | Err(_) => break,
                }
            }
        }
    }
}

/// 把一批外部输入合并为一次 `append_batch` 刷盘，刷盘成功后统一派发副作用并回执。
///
/// 事件排列顺序固定为 `[输入1, 命令..., 输入2, 命令...]`：由于文件写入按字节顺序进行，
/// 掉电撕裂后 `open` 截断出的任何完整记录前缀都天然保持该顺序，不会出现“后一输入已落盘而前一输入
/// 命令缺失”的重放分歧；重放按命令前缀匹配跳过已落盘命令并把尾部未落盘命令放入 `pending_commands`。
///
/// 返回 `Ok(true)` 表示本批写入了终止事件，调用方应在回执完成后退出循环；返回 `Err` 表示整批 fsync
/// 失败或内部定时器输入失败，调用方必须终止循环任务，禁止继续使用已推进的内存状态机。
fn process_batch<W: Workflow, C, F: FnMut(EngineCommand)>(
    ctx: &LoopContext<C>,
    workflow: &mut W,
    clock: &C,
    timers: &mut TimerScheduler,
    batch: Vec<BatchItem>,
    sink: &mut F,
) -> Result<bool, RunError>
where
    C: Fn() -> u64 + Send + Sync + 'static,
{
    let n = batch.len();
    let mut inputs = Vec::with_capacity(n);
    let mut acks: Vec<Option<oneshot::Sender<Result<(), RunError>>>> = Vec::with_capacity(n);
    for item in batch {
        inputs.push(item.input);
        acks.push(item.ack);
    }

    let mut seq_cursor = lock_journal(&ctx.journal)?.next_seq(ctx.run_id);
    let mut to_persist = Vec::new();
    let mut staged_commands = Vec::new();
    // `applied[i]` 表示第 i 个输入已纳入 `to_persist` 并执行过状态机（或未执行的内部失败项标记见下）。
    let mut applied = vec![false; n];
    let mut handled = vec![false; n];
    let mut post_errors: Vec<Option<RunError>> = (0..n).map(|_| None).collect();
    let mut run_finished = false;
    let mut internal_error: Option<RunError> = None;

    for (i, input) in inputs.into_iter().enumerate() {
        if run_finished {
            break;
        }
        if let RunInput::TimerFired { timer_id } = &input {
            timers.retire(*timer_id);
        }

        let (event, resolved_event) =
            match build_input_event(ctx.blobs.as_ref(), clock, ctx.run_id, seq_cursor, input) {
                Ok(pair) => pair,
                Err(err) => {
                    // 输入事件尚未写入任何字节，直接失败该条而不占用 seq；后续输入继续使用当前游标。
                    handled[i] = true;
                    if let Some(ack) = acks[i].take() {
                        let _ = ack.send(Err(err));
                    } else {
                        // 内部 TimerDue 输入失败且无 ack 通道，提交前面已成功构造的事件后终止循环。
                        internal_error = Some(err);
                        break;
                    }
                    continue;
                }
            };

        match &event.kind {
            EventKind::ActivityCompleted {
                result_ref: Some(_),
                ..
            } => crash_point("activity_completed_blob_before_event_append"),
            EventKind::TimerFired { .. } => crash_point("timer_due_before_fired_event_append"),
            _ => {}
        }

        // 输入事件先进入待写批次：与 Durable 路径一致，即使随后 on_event 返回错误，
        // 该输入事件仍保留在日志中，重放时会在同一位置重现该错误。
        to_persist.push(event);
        seq_cursor += 1;

        match workflow.on_event(&resolved_event) {
            Ok(commands) => {
                applied[i] = true;
                for cmd in commands {
                    match build_command_event(
                        ctx.blobs.as_ref(),
                        clock,
                        ctx.run_id,
                        seq_cursor,
                        cmd,
                    ) {
                        Ok((cmd_event, engine_cmd, terminal)) => {
                            match &cmd_event.kind {
                                EventKind::ActivityScheduled { .. } => {
                                    crash_point("schedule_event_before_append");
                                }
                                EventKind::RunCompleted { .. } => {
                                    crash_point("completion_event_before_append");
                                }
                                _ => {}
                            }
                            to_persist.push(cmd_event);
                            seq_cursor += 1;
                            staged_commands.push(engine_cmd);
                            if terminal {
                                run_finished = true;
                                break;
                            }
                        }
                        Err(err) => {
                            // 命令 blob 写入失败：输入事件与此前已构造命令事件仍在 `to_persist` 中，
                            // 重启重放会跳过这些已落盘命令并把剩余命令放入 pending_commands 补写。
                            post_errors[i] = Some(err);
                            break;
                        }
                    }
                }
            }
            Err(wf_err) => {
                applied[i] = true;
                post_errors[i] = Some(RunError::Workflow(wf_err));
            }
        }
    }

    if !to_persist.is_empty()
        && let Err(err) = lock_journal(&ctx.journal)?.append_batch(&to_persist)
    {
        // 整批不部分 ack：所有尚未回执的调用方收到同一类别的 Journal 错误。
        for slot in &mut acks {
            if let Some(ack) = slot.take() {
                let _ = ack.send(Err(RunError::Journal(err.duplicate())));
            }
        }
        return Err(RunError::Journal(err));
    }

    // 批次已整体 fsync 成功。以下钩子对应 GroupCommit 下“批次已落盘、副作用未派发/未确认”的崩溃边界；
    // 状态机为纯函数，崩溃后重放会重新得到相同命令并跳过已落盘的命令事件，与逐条路径恢复结果一致。
    for persisted in &to_persist {
        match &persisted.kind {
            EventKind::ActivityCompleted { .. } => {
                crash_point("activity_completed_event_after_append");
            }
            EventKind::TimerFired { .. } => crash_point("timer_fired_event_after_append"),
            _ => {}
        }
    }

    for engine_cmd in staged_commands {
        dispatch_persisted_cmd(ctx, timers, clock, engine_cmd, sink);
    }

    for i in 0..n {
        if let Some(ack) = acks[i].take() {
            let result = if handled[i] {
                // `handled` 为 true 时 ack 已在准备失败分支取走并发送，正常不会走到这里。
                continue;
            } else if applied[i] {
                match post_errors[i].take() {
                    Some(err) => Err(err),
                    None => Ok(()),
                }
            } else {
                // 排在终止输入之后的批内输入未写入日志，循环即将退出，返回 Closed。
                Err(RunError::Closed)
            };
            let _ = ack.send(result);
        }
    }

    if let Some(err) = internal_error {
        return Err(err);
    }
    Ok(run_finished)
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

#[cfg(test)]
mod batch_tests {
    use super::*;
    use crate::journal::GroupCommitConfig;
    use schema::{EventEnvelope, RunId, StepId, WorkflowError, canonical_state_hash};
    use std::num::NonZeroUsize;
    use std::time::Duration;
    use tokio::sync::Barrier;

    #[derive(Debug, Default)]
    struct CounterWorkflow {
        count: u64,
    }

    impl Workflow for CounterWorkflow {
        type State = u64;

        fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
            if let EventKind::SignalReceived { name, .. } = &event.kind {
                match name.as_str() {
                    "finish" => {
                        self.count += 1;
                        return Ok(vec![Command::CompleteRun {
                            result: b"done".to_vec(),
                        }]);
                    }
                    "schedule" => {
                        self.count += 1;
                        let step_id: StepId = self.count;
                        return Ok(vec![Command::ScheduleActivity {
                            step_id,
                            name: "noop".to_string(),
                            params: b"p".to_vec(),
                            timeout_ms: 1_000,
                            max_attempts: 1,
                        }]);
                    }
                    "wf_err" => {
                        return Err(WorkflowError::InvalidTransition("bad signal".to_string()));
                    }
                    _ => self.count += 1,
                }
            }
            Ok(vec![])
        }

        fn state_hash(&self) -> Digest {
            canonical_state_hash(&self.count).unwrap()
        }
    }

    fn fixed_clock() -> u64 {
        1_700_000_000_000
    }

    fn signal(name: &str) -> RunInput {
        RunInput::Signal {
            name: name.to_string(),
            payload: b"p".to_vec(),
        }
    }

    fn create_journal_with_start(path: &std::path::Path, run_id: RunId) -> Journal {
        let mut journal = Journal::create(path).unwrap();
        let started = make_event(
            run_id,
            0,
            1_700_000_000_000,
            EventKind::RunStarted {
                workflow: "counter".to_string(),
                input_digest: Digest::of_bytes(b""),
                input_inline: Some(Vec::new()),
                input_ref: None,
            },
        );
        journal.append(&started).unwrap();
        journal
    }

    fn group_config(max_batch_size: usize, max_delay_ms: u64) -> GroupCommitConfig {
        GroupCommitConfig {
            max_batch_size: NonZeroUsize::new(max_batch_size).unwrap(),
            max_delay: Duration::from_millis(max_delay_ms),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_reduces_fsync_calls_and_acks_only_after_flush() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();

        // 1. 直接对同一批 8 个零命令输入调用 process_batch：整批只产生 1 次批次 fsync。
        let batch_path = dir.path().join("batch.jsonl");
        let mut journal = create_journal_with_start(&batch_path, run_id);
        let mut timers = TimerScheduler::new();
        let clock: fn() -> u64 = fixed_clock;
        {
            let shared = Arc::new(Mutex::new(journal));
            let ctx = LoopContext {
                run_id,
                journal: shared.clone(),
                blobs: None,
                executor: None,
                handle: RunHandle {
                    tx: mpsc::channel(8).0,
                },
            };
            let mut wf = CounterWorkflow::default();
            let mut items = Vec::new();
            let mut receivers = Vec::new();
            for _ in 0..8 {
                let (tx, rx) = oneshot::channel();
                receivers.push(rx);
                items.push(BatchItem {
                    input: signal("tick"),
                    ack: Some(tx),
                });
            }
            assert!(
                !process_batch(&ctx, &mut wf, &clock, &mut timers, items, &mut |_| {}).unwrap()
            );
            for mut rx in receivers {
                assert!(rx.try_recv().unwrap().is_ok());
            }
            let guard = ctx.journal.lock().unwrap();
            assert_eq!(
                guard.batch_fsyncs(),
                2,
                "1 fsync for RunStarted + 1 fsync for 8 merged inputs"
            );
            assert_eq!(guard.read_events().unwrap().len(), 9);
        }

        // 2. 端到端 GroupCommit 循环：32 个并发输入全部确认后，只读扫描即可读到完整连续前缀。
        journal = create_journal_with_start(&path, run_id);
        let (handle, task) = spawn_run_loop_with_durability(
            journal,
            CounterWorkflow::default(),
            None,
            Durability::GroupCommit(group_config(16, 50)),
            fixed_clock,
            |_| {},
        )
        .await
        .unwrap();

        let concurrency = 32usize;
        let barrier = Arc::new(Barrier::new(concurrency));
        let mut producers = Vec::new();
        for _ in 0..concurrency {
            let handle = handle.clone();
            let barrier = barrier.clone();
            producers.push(tokio::spawn(async move {
                barrier.wait().await;
                handle.send(signal("tick")).await
            }));
        }
        for p in producers {
            p.await.unwrap().expect("all concurrent inputs acked");
        }
        let persisted = Journal::read_events_readonly(&path).unwrap();
        assert_eq!(persisted.len(), 1 + concurrency);
        for (idx, e) in persisted.iter().enumerate() {
            assert_eq!(e.seq, idx as u64);
        }

        handle.send(signal("finish")).await.unwrap();
        task.await.unwrap().unwrap();

        let reopened = Journal::open(&path).unwrap();
        let all_events = reopened.read_events().unwrap();
        let outcome = crate::replay::replay(CounterWorkflow::default(), &all_events).unwrap();
        assert_eq!(outcome.workflow.count, (concurrency + 1) as u64);
        assert!(outcome.pending_commands.is_empty());
    }

    #[test]
    fn durable_baseline_uses_one_fsync_per_input_without_commands() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();
        let journal = create_journal_with_start(&path, run_id);
        let shared = Arc::new(Mutex::new(journal));
        let clock: fn() -> u64 = fixed_clock;
        let ctx = LoopContext {
            run_id,
            journal: shared.clone(),
            blobs: None,
            executor: None,
            handle: RunHandle {
                tx: mpsc::channel(8).0,
            },
        };
        let mut wf = CounterWorkflow::default();
        let mut timers = TimerScheduler::new();

        for _ in 0..8 {
            process_input(
                &ctx,
                &mut wf,
                &clock,
                &mut timers,
                signal("tick"),
                &mut |_| {},
            )
            .unwrap();
        }
        let guard = ctx.journal.lock().unwrap();
        assert_eq!(
            guard.batch_fsyncs(),
            9,
            "1 fsync for RunStarted + 8 fsyncs for 8 separate appends"
        );
        assert_eq!(guard.read_events().unwrap().len(), 9);
    }

    #[tokio::test]
    async fn batch_terminal_event_closes_later_inputs_without_persisting_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();
        let journal = create_journal_with_start(&path, run_id);
        let shared = Arc::new(Mutex::new(journal));
        let ctx = LoopContext::<fn() -> u64> {
            run_id,
            journal: shared,
            blobs: None,
            executor: None,
            handle: {
                let (tx, _rx) = mpsc::channel(1);
                RunHandle { tx }
            },
        };
        let mut workflow = CounterWorkflow::default();
        let mut timers = TimerScheduler::new();
        let clock: fn() -> u64 = fixed_clock;

        let mut senders: Vec<_> = Vec::new();
        let mut items = Vec::new();
        for name in ["tick", "finish", "tick"] {
            let (tx, rx) = oneshot::channel();
            senders.push(rx);
            items.push(BatchItem {
                input: signal(name),
                ack: Some(tx),
            });
        }

        let finished =
            process_batch(&ctx, &mut workflow, &clock, &mut timers, items, &mut |_| {}).unwrap();
        assert!(finished);
        assert!(senders[0].try_recv().unwrap().is_ok());
        assert!(senders[1].try_recv().unwrap().is_ok());
        assert!(matches!(
            senders[2].try_recv().unwrap(),
            Err(RunError::Closed)
        ));

        drop(ctx);
        let reopened = Journal::open(&path).unwrap();
        let events = reopened.read_events().unwrap();
        assert_eq!(events.len(), 1 + 2 + 1);
        assert!(matches!(
            events.last().unwrap().kind,
            EventKind::RunCompleted { .. }
        ));
    }

    #[tokio::test]
    async fn batch_flush_failure_nacks_entire_batch_and_leaves_reopenable_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();
        let mut journal = create_journal_with_start(&path, run_id);
        journal.make_write_fail_for_test(&path);
        let shared = Arc::new(Mutex::new(journal));
        let ctx = LoopContext::<fn() -> u64> {
            run_id,
            journal: shared,
            blobs: None,
            executor: None,
            handle: {
                let (tx, _rx) = mpsc::channel(1);
                RunHandle { tx }
            },
        };
        let mut workflow = CounterWorkflow::default();
        let mut timers = TimerScheduler::new();
        let clock: fn() -> u64 = fixed_clock;

        let mut receivers: Vec<_> = Vec::new();
        let mut items = Vec::new();
        for _ in 0..4 {
            let (tx, rx) = oneshot::channel();
            receivers.push(rx);
            items.push(BatchItem {
                input: signal("tick"),
                ack: Some(tx),
            });
        }

        let result = process_batch(&ctx, &mut workflow, &clock, &mut timers, items, &mut |_| {});
        assert!(matches!(result, Err(RunError::Journal(_))));
        for mut rx in receivers {
            assert!(matches!(rx.try_recv().unwrap(), Err(RunError::Journal(_))));
        }

        drop(ctx);
        let reopened = Journal::open(&path).unwrap();
        assert_eq!(reopened.read_events().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn recovery_prefix_matching_completes_partially_persisted_commands_under_group_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let run_id = RunId::new();
        let mut journal = create_journal_with_start(&path, run_id);

        // 构造一次 on_event 只落盘了一半命令事件的状态：
        // 先让 input(seq 1) 触发两条命令（这里手动写第一条 ActivityScheduled），第二条命令缺失。
        let cmd_a = Command::ScheduleActivity {
            step_id: 10,
            name: "noop".to_string(),
            params: b"p".to_vec(),
            timeout_ms: 1_000,
            max_attempts: 1,
        };
        let input_ev = make_event(
            run_id,
            1,
            fixed_clock(),
            EventKind::SignalReceived {
                name: "schedule_two".to_string(),
                payload_digest: Digest::of_bytes(b"p"),
                payload_inline: Some(b"p".to_vec()),
                payload_ref: None,
            },
        );

        #[derive(Debug, Default)]
        struct TwoCmdWorkflow;
        impl Workflow for TwoCmdWorkflow {
            type State = ();
            fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
                match &event.kind {
                    EventKind::SignalReceived { name, .. } if name == "schedule_two" => Ok(vec![
                        Command::ScheduleActivity {
                            step_id: 10,
                            name: "noop".to_string(),
                            params: b"p".to_vec(),
                            timeout_ms: 1_000,
                            max_attempts: 1,
                        },
                        Command::ScheduleActivity {
                            step_id: 20,
                            name: "noop".to_string(),
                            params: b"p".to_vec(),
                            timeout_ms: 1_000,
                            max_attempts: 1,
                        },
                    ]),
                    _ => Ok(vec![]),
                }
            }
            fn state_hash(&self) -> Digest {
                Digest::of_bytes(b"")
            }
        }

        let (ev_a, _, _) = build_command_event(None, &fixed_clock, run_id, 2, cmd_a).unwrap();
        journal.append_batch(&[input_ev, ev_a]).unwrap();
        drop(journal);

        let journal = Journal::open(&path).unwrap();
        let dispatched = Arc::new(Mutex::new(Vec::new()));
        let dispatched_sink = dispatched.clone();
        let (_handle, task) = spawn_run_loop_with_durability(
            journal,
            TwoCmdWorkflow,
            None,
            Durability::GroupCommit(group_config(8, 5)),
            fixed_clock,
            move |cmd| dispatched_sink.lock().unwrap().push(cmd),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let journal = Journal::open(&path).unwrap();
        let events = journal.read_events().unwrap();
        let outcome = crate::replay::replay(TwoCmdWorkflow, &events).unwrap();
        assert!(outcome.pending_commands.is_empty());
        assert_eq!(outcome.pending_activities.len(), 2);
        // step 10 已落盘调度在恢复时重发一次（CP4），step 20 补写事件后派发一次（CP1），共 2 次派发。
        let mut ids: Vec<_> = dispatched
            .lock()
            .unwrap()
            .iter()
            .filter_map(|c| match c {
                EngineCommand::ScheduleActivity { step_id, .. } => Some(*step_id),
                _ => None,
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![10, 20]);
        // 日志只有一条 step 10 的 ActivityScheduled（seq 2）与一条补写的 step 20（seq 3）。
        assert_eq!(events.len(), 4);
        drop(task);
    }
}
