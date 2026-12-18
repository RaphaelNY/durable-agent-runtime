//! 内存适配器：`Execution` 端口的进程内测试替身。
//!
//! - **职责**：在内存中维护每个 run 的事件序列与工作流实例，提供与 durable 适配器一致的
//!   start / signal / query / cancel / capabilities 行为，供 conformance suite 与上层 harness 使用。
//! - **保存的状态**：`MemoryRuntime::runs` 保存 `RunId -> MemoryRun`；每个 `MemoryRun` 持有
//!   按 seq 连续追加的事件副本、当前工作流实例与由事件推导的状态摘要。所有状态只在进程内，
//!   适配器销毁或进程崩溃后清空。
//! - **依赖方向**：只依赖 `schema` 的事件与工作流契约，不依赖 `engine`、磁盘或 blob store；
//!   命令到事件的映射在本模块独立实现，通过 conformance suite 验证与 durable 适配器行为一致。
//! - **并发假设**：`runs` 由 `std::sync::Mutex` 保护，每个操作在单次持锁内完成整个事件追加与
//!   命令推进；同一 run 的处理天然串行，不另起单写者任务。trait 方法返回 `std::future::ready`，
//!   不跨锁、不跨 await 持有状态。
//! - **顺序与状态哈希不变量**：事件 `seq` 等于 `events.len()`，只在追加前按当前长度计算；
//!   每个追加事件都调用 `Workflow::on_event`（包括命令事件），使 query 返回的 `state_hash`
//!   与 durable 适配器“重放全部事件”得到的结果一致；进入终态后剩余命令被忽略。
//! - **失败与恢复语义**：`Workflow::on_event` 返回错误映射为 `ExecutionError::Backend`；
//!   与 durable 适配器相同，输入事件在驱动状态机前先进入事件序列，失败时已追加事件保留。
//!   未知 run、未知工作流、对终态 run 发送 signal 分别返回统一错误分类；不提供持久化与崩溃恢复
//!   （`Capabilities::durable = false`），定时器只记录事件不驱动到期（`Capabilities::timers = false`）。

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use schema::{
    CURRENT_SCHEMA_VERSION, Command, Digest, ErrorClass, EventEnvelope, EventId, EventKind,
    IdempotencyKey, RunId,
};

use crate::api::{
    Capabilities, Execution, ExecutionError, RunStatus, RunView, Signal, StartRequest,
};
use crate::workflow::{ErasedWorkflow, WorkflowCatalog};

/// 进程内执行适配器。
///
/// 构造后不启动后台任务；所有操作通过 `runs` 互斥锁串行访问。适配器可在多线程间共享，
/// 但同一实例内的不同 run 操作也共用同一把锁，换取实现简单与状态一致性。
pub struct MemoryRuntime {
    /// 工作流目录；每次 `start` 都从中创建全新实例，不在 run 之间复用状态机。
    catalog: Arc<dyn WorkflowCatalog>,
    /// 全部 run 的内存状态；锁覆盖一次完整操作，保证事件序号与状态机调用不被并发打乱。
    runs: Mutex<HashMap<RunId, MemoryRun>>,
}

/// 单个 run 在内存中的完整状态。
struct MemoryRun {
    /// run 标识符；用于构造事件信封与派生幂等键，创建后不变。
    run_id: RunId,
    /// 启动请求中的工作流名称；query 原样返回，不随事件变化。
    workflow_name: String,
    /// 按 seq 连续追加的事件序列；不变式：`events[i].seq == i as u64`。
    events: Vec<EventEnvelope>,
    /// 单一活跃状态机实例；输入事件与命令事件都经过它推进状态，供 query 计算 state_hash。
    workflow: Box<dyn ErasedWorkflow>,
    /// 由已追加事件推导的运行状态；非 `Running` 后不再接受 signal 或追加命令事件。
    status: RunStatus,
}

/// 构造内存事件信封。
///
/// `seq` 由调用方按 `events.len()` 传入，保证序号严格连续；`ts_ms` 固定为 0，
/// 因为内存适配器不建模注入时钟，query 也不暴露事件时间戳。
fn event(run_id: RunId, seq: u64, kind: EventKind) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id,
        seq,
        ts_ms: 0,
        schema_version: CURRENT_SCHEMA_VERSION,
        kind,
    }
}

impl MemoryRuntime {
    /// 创建空内存运行时。
    ///
    /// 输入约束：`catalog` 必须注册所有将通过本适配器 `start` 的工作流名称；未注册名称在
    /// `start` 时返回 `ExecutionError::UnknownWorkflow`。构造不读取持久状态，重复调用得到的
    /// 适配器互不共享 run。
    pub fn new(catalog: Arc<dyn WorkflowCatalog>) -> Self {
        Self {
            catalog,
            runs: Mutex::new(HashMap::new()),
        }
    }

    /// 同步创建 run 并应用 `RunStarted`。
    ///
    /// 先创建工作流实例与 `MemoryRun`，再追加 `RunStarted` 并驱动状态机产生的初始命令；
    /// 只有全部步骤成功才把 run 插入 `runs` 映射，失败时调用方拿不到 `RunId`，映射中不留下半成品。
    /// 已终止的 run 仍保留在映射中，供 query 读取摘要以及 cancel 幂等判断。
    fn start_sync(&self, request: StartRequest) -> Result<RunId, ExecutionError> {
        let workflow = self
            .catalog
            .create(&request.workflow)
            .ok_or_else(|| ExecutionError::UnknownWorkflow(request.workflow.clone()))?;
        let run_id = RunId::new();
        let input_digest = Digest::of_bytes(&request.input);
        let mut run = MemoryRun {
            run_id,
            workflow_name: request.workflow.clone(),
            events: Vec::new(),
            workflow,
            status: RunStatus::Running,
        };
        // seq 0 固定为 RunStarted；内存适配器没有 blob store，输入直接内联进事件。
        let started = event(
            run_id,
            0,
            EventKind::RunStarted {
                workflow: request.workflow,
                input_digest,
                input_inline: Some(request.input),
                input_ref: None,
            },
        );
        self.apply_input(&mut run, started)?;
        self.runs.lock().unwrap().insert(run_id, run);
        Ok(run_id)
    }

    /// 同步向运行中的 run 投递 `SignalReceived`。
    ///
    /// 错误条件：run 不存在返回 `RunNotFound`；状态不是 `Running` 返回 `RunTerminal`，
    /// 且不追加任何事件。信号载荷直接内联（内存适配器不写 blob），事件追加与命令推进在
    /// 同一次持锁内完成，返回时 query 已能看到该信号或它派生的终止状态。
    fn signal_sync(&self, run_id: RunId, signal: Signal) -> Result<(), ExecutionError> {
        let mut runs = self.runs.lock().unwrap();
        let run = runs
            .get_mut(&run_id)
            .ok_or(ExecutionError::RunNotFound(run_id))?;
        if run.status != RunStatus::Running {
            return Err(ExecutionError::RunTerminal(run_id));
        }
        // 新事件的 seq 取当前事件数：events 不变式保证这是唯一合法的下一序号。
        let seq = run.events.len() as u64;
        let payload_digest = Digest::of_bytes(&signal.payload);
        let received = event(
            run_id,
            seq,
            EventKind::SignalReceived {
                name: signal.name,
                payload_digest,
                payload_inline: Some(signal.payload),
                payload_ref: None,
            },
        );
        self.apply_input(run, received)
    }

    /// 返回当前内存状态摘要。
    ///
    /// `last_seq` 取最后一条事件序号；正常 run 至少包含 seq 0 的 `RunStarted`。
    /// `state_hash` 直接读取活动工作流实例，其状态来自逐事件调用 `on_event`，与重放同一事件序列得到的状态一致。
    fn query_sync(&self, run_id: RunId) -> Result<RunView, ExecutionError> {
        let runs = self.runs.lock().unwrap();
        let run = runs
            .get(&run_id)
            .ok_or(ExecutionError::RunNotFound(run_id))?;
        Ok(RunView {
            run_id,
            workflow: run.workflow_name.clone(),
            status: run.status.clone(),
            last_seq: run.events.last().map(|e| e.seq).unwrap_or(0),
            state_hash: run.workflow.state_hash(),
        })
    }

    /// 同步提交 `CancelRequested`。
    ///
    /// 对已终止 run 幂等返回 `Ok(())`，不追加事件；对运行中 run 追加事件并交给状态机，
    /// 是否立即产生 `FailRun(Cancelled)` 由工作流决定。工作流返回空命令时 run 保持 `Running`，
    /// 后续 signal 仍可按其状态机规则处理，模拟取消请求与晚到事实并存的语义。
    fn cancel_sync(&self, run_id: RunId) -> Result<(), ExecutionError> {
        let mut runs = self.runs.lock().unwrap();
        let run = runs
            .get_mut(&run_id)
            .ok_or(ExecutionError::RunNotFound(run_id))?;
        if run.status != RunStatus::Running {
            return Ok(());
        }
        let seq = run.events.len() as u64;
        let cancelled = event(run_id, seq, EventKind::CancelRequested);
        self.apply_input(run, cancelled)
    }

    /// 追加一个输入事件并驱动状态机产生、应用后续命令。
    ///
    /// 写入顺序与 durable 适配器一致：先把输入事件推入 `events` 再调用 `on_event`，
    /// 这样状态机回调期间 `events.len() - 1` 已包含当前事件；若 `on_event` 返回错误，
    /// 错误映射为 `Backend`，已推入的事件保留，便于定位失败时的状态。命令事件由
    /// `apply_commands` 继续追加。
    fn apply_input(&self, run: &mut MemoryRun, input: EventEnvelope) -> Result<(), ExecutionError> {
        run.events.push(input.clone());
        let commands = run
            .workflow
            .on_event(&input)
            .map_err(|e| ExecutionError::Backend(e.to_string()))?;
        self.apply_commands(run, commands)
    }

    /// 按状态机返回顺序把命令转换为事件并写入。
    ///
    /// 终态保护：一旦某条命令使 `status` 离开 `Running`，后续命令直接忽略，对应 durable 循环
    /// 写入终止事件后停止派发。命令按返回顺序处理，事件 `seq` 由 `append_command_event` 递增，
    /// 保证同一事件序列重复执行得到相同结果。
    fn apply_commands(
        &self,
        run: &mut MemoryRun,
        commands: Vec<Command>,
    ) -> Result<(), ExecutionError> {
        for command in commands {
            if run.status != RunStatus::Running {
                break;
            }
            match command {
                Command::CompleteRun { result } => {
                    // RunCompleted 只保存结果摘要；完整 result 字节不进入事件，query 只能看到摘要。
                    let result_digest = Digest::of_bytes(&result);
                    self.append_command_event(
                        run,
                        EventKind::RunCompleted { result_digest },
                        Some(RunStatus::Completed { result_digest }),
                    )?;
                }
                Command::FailRun { error_class } => {
                    // Cancelled 使用独立状态，便于调用方区分业务失败与取消终止。
                    let status = if error_class == ErrorClass::Cancelled {
                        RunStatus::Cancelled
                    } else {
                        RunStatus::Failed { error_class }
                    };
                    self.append_command_event(
                        run,
                        EventKind::RunFailed { error_class },
                        Some(status),
                    )?;
                }
                Command::ScheduleActivity {
                    step_id,
                    name,
                    params,
                    timeout_ms,
                    max_attempts,
                } => {
                    let params_digest = Digest::of_bytes(&params);
                    // 幂等键与 durable 侧使用同一 derive(run_id, step_id) 公式，保证事件语义一致。
                    let idempotency_key = IdempotencyKey::derive(run.run_id, step_id).to_string();
                    // 内存适配器不实现 blob 存储与活动执行：参数始终内联保存，事件写入后 run 保持 Running。
                    let kind = EventKind::ActivityScheduled {
                        step_id,
                        name,
                        params_digest,
                        params_inline: Some(params),
                        params_ref: None,
                        idempotency_key,
                        timeout_ms,
                        max_attempts,
                    };
                    self.append_command_event(run, kind, None)?;
                }
                Command::SetTimer {
                    timer_id,
                    fire_at_ms,
                } => {
                    // 内存适配器不驱动定时器：只记录 TimerSet，不产生 TimerFired（timers = false）。
                    let kind = EventKind::TimerSet {
                        timer_id,
                        fire_at_ms,
                    };
                    self.append_command_event(run, kind, None)?;
                }
            }
        }
        Ok(())
    }

    /// 追加一个命令事件，并在需要时更新终态。
    ///
    /// 命令事件同样交给 `Workflow::on_event`，使状态演进与 durable 适配器“重放全部事件”的路径一致，
    /// 从而保证 query 的 `state_hash` 可比。命令事件返回的命令被忽略，避免在命令事件上再次触发
    /// 命令造成递归。`status` 在事件写入流程后设置，同一把锁保证 query 看不到中间状态。
    fn append_command_event(
        &self,
        run: &mut MemoryRun,
        kind: EventKind,
        status: Option<RunStatus>,
    ) -> Result<(), ExecutionError> {
        let seq = run.events.len() as u64;
        let envelope = event(run.run_id, seq, kind);
        // 与重放路径一致：命令事件也交给状态机，使 state_hash 与持久适配器重放结果一致。
        let _ = run
            .workflow
            .on_event(&envelope)
            .map_err(|e| ExecutionError::Backend(e.to_string()))?;
        run.events.push(envelope);
        if let Some(status) = status {
            run.status = status;
        }
        Ok(())
    }
}

impl Execution for MemoryRuntime {
    /// 内存适配器不持久化、不驱动定时器，但支持信号与取消。
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            durable: false,
            signals: true,
            timers: false,
            cancel: true,
        }
    }

    /// 同步完成 start 后立即以 ready future 返回；没有后台任务或跨 await 状态。
    fn start(
        &self,
        request: StartRequest,
    ) -> impl Future<Output = Result<RunId, ExecutionError>> + Send {
        std::future::ready(self.start_sync(request))
    }

    /// 同步完成 signal 后立即以 ready future 返回。
    fn signal(
        &self,
        run_id: RunId,
        signal: Signal,
    ) -> impl Future<Output = Result<(), ExecutionError>> + Send {
        std::future::ready(self.signal_sync(run_id, signal))
    }

    /// 在持有互斥锁期间读取当前状态快照并立即返回。
    fn query(&self, run_id: RunId) -> impl Future<Output = Result<RunView, ExecutionError>> + Send {
        std::future::ready(self.query_sync(run_id))
    }

    /// 同步完成 cancel 后立即以 ready future 返回。
    fn cancel(&self, run_id: RunId) -> impl Future<Output = Result<(), ExecutionError>> + Send {
        std::future::ready(self.cancel_sync(run_id))
    }
}
