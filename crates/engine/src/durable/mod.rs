//! Durable 适配器：把 `execution::Execution` 端口实现到 Journal、重放与单写者事件循环上。
//!
//! - **职责**：为每个 run 建立独立目录与 Journal，处理 start / signal / query / cancel / capabilities；
//!   查询通过只读扫描日志并重放得到状态摘要，不依赖进程内缓存。
//! - **状态**：活跃 run 的 `RunHandle` 保存在内存映射中；持久事实全部在
//!   `<root>/runs/<run_id>/journal.jsonl` 与 `<root>/blobs/`。进程重启后 query 仍可读取磁盘状态，
//!   但 signal 与 cancel 需要重新挂载事件循环（当前 v0 未实现重新加载）。
//! - **顺序不变量**：start 在写入 `RunStarted` 前先把超过 8 KiB 的输入写入 blob store；
//!   signal 与 cancel 经单写者队列串行处理；query 只读扫描日志，不截断也不修改文件。
//! - **并发假设**：`DurableRuntime` 可被共享，多个 run 的句柄并发使用；同一 run 的全部写入由
//!   对应单写者循环串行化。查询读取的是已验证日志前缀，运行中可能暂时落后于最新写入。
//! - **崩溃语义**：`RunStarted` / `SignalReceived` / `CancelRequested` 刷盘后成为事实；
//!   输入或信号 blob 先落盘再写事件，崩溃只留下孤儿 blob；写入前崩溃由 `ExecutionError::Backend`
//!   报告，日志保持原样。

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use execution::{
    Capabilities, ErasedWorkflow, Execution, ExecutionError, RunStatus, RunView, Signal,
    StartRequest, WorkflowCatalog,
};
use schema::{
    CURRENT_SCHEMA_VERSION, Command, Digest, ErrorClass, EventEnvelope, EventId, EventKind, RunId,
    Workflow, WorkflowError,
};

use crate::activity::ActivityExecutor;
use crate::journal::Journal;
use crate::replay::replay;
use crate::runtime::{
    RunError, RunHandle, RunInput, resolve_event_blobs, spawn_run_loop_with_executor,
};

/// 与 ADR-0008 一致的单载荷内联阈值。
const INLINE_PAYLOAD_LIMIT: usize = 8 * 1024;

/// 将擦除状态类型的工作流适配为 runtime 所需的 `Workflow` 实现。
///
/// `State` 使用占位类型 `()`，运行时只调用 `on_event` 与 `state_hash`，不读取具体状态结构。
struct CatalogWorkflow(Box<dyn ErasedWorkflow>);

impl Workflow for CatalogWorkflow {
    type State = ();

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        self.0.on_event(event)
    }

    fn state_hash(&self) -> Digest {
        self.0.state_hash()
    }
}

/// 基于本地 Journal 与 BlobStore 的持久化执行适配器。
pub struct DurableRuntime<C> {
    root: PathBuf,
    catalog: Arc<dyn WorkflowCatalog>,
    executor: Arc<ActivityExecutor<C>>,
    clock: C,
    runs: Mutex<HashMap<RunId, RunHandle>>,
}

impl<C> DurableRuntime<C>
where
    C: Fn() -> u64 + Send + Sync + Clone + 'static,
{
    /// 打开或创建适配器根目录；`runs/` 目录不存在时创建。
    ///
    /// 输入约束：`executor` 的 blob store 用作共享内容寻址存储；`catalog` 必须注册所有将在
    /// 本适配器上启动的工作流名称。重复调用会复用已有目录，不会清空已有 run 日志。
    ///
    /// 重开已有目录时，历史 run 只能通过 `query` 读取磁盘状态；`signal` 与 `cancel` 依赖
    /// 进程内活跃句柄，未重新挂载的旧 run 返回 `ExecutionError::RunNotFound`。
    pub fn open(
        root: impl AsRef<Path>,
        catalog: Arc<dyn WorkflowCatalog>,
        executor: Arc<ActivityExecutor<C>>,
        clock: C,
    ) -> Result<Self, ExecutionError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join("runs"))
            .map_err(|e| ExecutionError::Backend(format!("create runs directory: {e}")))?;
        Ok(Self {
            root,
            catalog,
            executor,
            clock,
            runs: Mutex::new(HashMap::new()),
        })
    }

    fn journal_path(&self, run_id: RunId) -> PathBuf {
        self.root
            .join("runs")
            .join(run_id.to_string())
            .join("journal.jsonl")
    }

    fn handle(&self, run_id: RunId) -> Result<RunHandle, ExecutionError> {
        self.runs
            .lock()
            .unwrap()
            .get(&run_id)
            .cloned()
            .ok_or(ExecutionError::RunNotFound(run_id))
    }

    async fn start_impl(&self, request: StartRequest) -> Result<RunId, ExecutionError> {
        let workflow = self
            .catalog
            .create(&request.workflow)
            .ok_or_else(|| ExecutionError::UnknownWorkflow(request.workflow.clone()))?;
        let run_id = RunId::new();
        let input_digest = Digest::of_bytes(&request.input);
        let (input_inline, input_ref) = if request.input.len() <= INLINE_PAYLOAD_LIMIT {
            (Some(request.input.clone()), None)
        } else {
            let blob_ref = self
                .executor
                .blob_store()
                .put(&request.input)
                .map_err(|e| ExecutionError::Backend(format!("store input blob: {e}")))?;
            (None, Some(blob_ref))
        };

        let run_dir = self.root.join("runs").join(run_id.to_string());
        fs::create_dir_all(&run_dir)
            .map_err(|e| ExecutionError::Backend(format!("create run directory: {e}")))?;
        let journal_path = run_dir.join("journal.jsonl");
        let mut journal = Journal::create(&journal_path)
            .map_err(|e| ExecutionError::Backend(format!("create journal: {e}")))?;
        let started = EventEnvelope {
            event_id: EventId::new(),
            run_id,
            seq: 0,
            ts_ms: (self.clock)(),
            schema_version: CURRENT_SCHEMA_VERSION,
            kind: EventKind::RunStarted {
                workflow: request.workflow,
                input_digest,
                input_inline,
                input_ref,
            },
        };
        journal
            .append(&started)
            .map_err(|e| ExecutionError::Backend(format!("append RunStarted: {e}")))?;

        let (handle, task) = spawn_run_loop_with_executor(
            journal,
            CatalogWorkflow(workflow),
            self.executor.clone(),
            self.clock.clone(),
            |_| {},
        )
        .await
        .map_err(|e| ExecutionError::Backend(e.to_string()))?;
        // 循环任务在后台推进；句柄用于后续 signal / cancel。终止事件写入或后端错误后任务自行结束。
        drop(task);
        self.runs.lock().unwrap().insert(run_id, handle);
        Ok(run_id)
    }

    async fn signal_impl(&self, run_id: RunId, signal: Signal) -> Result<(), ExecutionError> {
        let handle = self.handle(run_id)?;
        match handle
            .send(RunInput::Signal {
                name: signal.name,
                payload: signal.payload,
            })
            .await
        {
            Ok(()) => Ok(()),
            Err(RunError::Closed) => self.error_for_closed_run(run_id).await,
            Err(err) => Err(ExecutionError::Backend(err.to_string())),
        }
    }

    async fn cancel_impl(&self, run_id: RunId) -> Result<(), ExecutionError> {
        let handle = self.handle(run_id)?;
        match handle.send(RunInput::Cancel).await {
            Ok(()) => Ok(()),
            Err(RunError::Closed) => match self.query_impl(run_id).await {
                Ok(view) if view.status != RunStatus::Running => Ok(()),
                Ok(_) => Err(ExecutionError::Backend(
                    "run loop closed while run is still running".to_string(),
                )),
                Err(err) => Err(err),
            },
            Err(err) => Err(ExecutionError::Backend(err.to_string())),
        }
    }

    async fn error_for_closed_run(&self, run_id: RunId) -> Result<(), ExecutionError> {
        match self.query_impl(run_id).await {
            Ok(view) if view.status != RunStatus::Running => {
                Err(ExecutionError::RunTerminal(run_id))
            }
            Ok(_) => Err(ExecutionError::Backend(
                "run loop closed while run is still running".to_string(),
            )),
            Err(err) => Err(err),
        }
    }

    async fn query_impl(&self, run_id: RunId) -> Result<RunView, ExecutionError> {
        let journal_path = self.journal_path(run_id);
        if !journal_path.exists() {
            return Err(ExecutionError::RunNotFound(run_id));
        }
        let mut events = Journal::read_events_readonly(&journal_path)
            .map_err(|e| ExecutionError::Backend(format!("read journal: {e}")))?;
        let Some(first) = events.first() else {
            return Err(ExecutionError::RunNotFound(run_id));
        };
        let workflow_name = match &first.kind {
            EventKind::RunStarted { workflow, .. } => workflow.clone(),
            other => {
                return Err(ExecutionError::Backend(format!(
                    "first event is not RunStarted: {other:?}"
                )));
            }
        };
        resolve_event_blobs(&mut events, self.executor.blob_store())
            .map_err(|e| ExecutionError::Backend(e.to_string()))?;
        let workflow = self.catalog.create(&workflow_name).ok_or_else(|| {
            ExecutionError::Backend(format!("workflow not registered: {workflow_name}"))
        })?;
        let outcome = replay(CatalogWorkflow(workflow), &events)
            .map_err(|e| ExecutionError::Backend(e.to_string()))?;
        let status = match events.last().map(|event| &event.kind) {
            Some(EventKind::RunCompleted { result_digest }) => RunStatus::Completed {
                result_digest: *result_digest,
            },
            Some(EventKind::RunFailed { error_class }) if *error_class == ErrorClass::Cancelled => {
                RunStatus::Cancelled
            }
            Some(EventKind::RunFailed { error_class }) => RunStatus::Failed {
                error_class: *error_class,
            },
            _ => RunStatus::Running,
        };
        Ok(RunView {
            run_id,
            workflow: workflow_name,
            status,
            last_seq: outcome.last_seq,
            state_hash: Workflow::state_hash(&outcome.workflow),
        })
    }
}

impl<C> Execution for DurableRuntime<C>
where
    C: Fn() -> u64 + Send + Sync + Clone + 'static,
{
    /// 声明全部能力：事件刷盘后持久化，定时器由单写者循环驱动。
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            durable: true,
            signals: true,
            timers: true,
            cancel: true,
        }
    }

    /// 写入输入 blob（超过 8 KiB 时）与 `RunStarted` 后启动单写者循环；每次调用创建新 `RunId`。
    fn start(
        &self,
        request: StartRequest,
    ) -> impl Future<Output = Result<RunId, ExecutionError>> + Send {
        self.start_impl(request)
    }

    /// 经单写者队列追加 `SignalReceived` 并处理完命令后返回；循环已终止时返回 `RunTerminal`。
    fn signal(
        &self,
        run_id: RunId,
        signal: Signal,
    ) -> impl Future<Output = Result<(), ExecutionError>> + Send {
        self.signal_impl(run_id, signal)
    }

    /// 只读扫描日志并重放计算摘要，不截断撕裂尾部，也不与写者争用文件锁；运行中可能暂时落后。
    fn query(&self, run_id: RunId) -> impl Future<Output = Result<RunView, ExecutionError>> + Send {
        self.query_impl(run_id)
    }

    /// 追加 `CancelRequested` 并交给状态机决定后续命令；对已终止 run 重复调用幂等返回成功。
    fn cancel(&self, run_id: RunId) -> impl Future<Output = Result<(), ExecutionError>> + Send {
        self.cancel_impl(run_id)
    }
}
