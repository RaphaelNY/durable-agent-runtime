//! Conformance suite v0：同一组行为断言同时运行在 durable 与内存适配器上。
//!
//! 套件覆盖 start / signal / query / cancel / capabilities 五个端口操作，使用下面三个
//! 固定工作流名称（[`WORKFLOW_IMMEDIATE`]、[`WORKFLOW_WAITER`]、[`WORKFLOW_CANCELLABLE`]）：
//! - `immediate`：在 `RunStarted` 时把输入字节作为结果直接完成；
//! - `waiter`：收到名为 `"approve"` 的 `SignalReceived` 后把载荷作为结果完成；
//! - `cancellable`：收到 `CancelRequested` 后以 `RunFailed(Cancelled)` 结束。
//!
//! 适配器必须通过 [`catalog`] 注册这三个工作流，并实现相同的错误与幂等语义。
//!
//! 后续纳入套件的场景清单：
//! - timer：到期触发与取消幂等，仅对声明 `capabilities().timers == true` 的适配器执行（当前由
//!   `engine` 的 `timer.rs` 集成测试单独覆盖）。
//! - checkpoint：快照写入原子性与水位恢复，依赖 P2 投影 checkpoint 格式定稿后补充。

use std::sync::Arc;
use std::time::Duration;

use schema::{
    Command, Digest, ErrorClass, EventEnvelope, Workflow, WorkflowError, canonical_state_hash,
};

use crate::api::{Execution, ExecutionError, RunStatus, RunView, Signal, StartRequest};
use crate::workflow::{WorkflowCatalog, WorkflowLibrary};

/// 立即回显输入并完成的工作流名称。
pub const WORKFLOW_IMMEDIATE: &str = "conformance.immediate";
/// 等待 `"approve"` 信号后完成的工作流名称。
pub const WORKFLOW_WAITER: &str = "conformance.waiter";
/// 收到取消请求后以 `Cancelled` 结束的工作流名称。
pub const WORKFLOW_CANCELLABLE: &str = "conformance.cancellable";

const APPROVE_SIGNAL: &str = "approve";

#[derive(Debug)]
struct ImmediateWorkflow {
    completed: bool,
}

impl Workflow for ImmediateWorkflow {
    type State = bool;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            schema::EventKind::RunStarted {
                input_inline,
                input_ref,
                ..
            } => {
                if input_ref.is_some() && input_inline.is_none() {
                    return Err(WorkflowError::InvalidTransition(
                        "RunStarted input blob was not resolved".to_string(),
                    ));
                }
                self.completed = true;
                Ok(vec![Command::CompleteRun {
                    result: input_inline.clone().unwrap_or_default(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.completed).unwrap()
    }
}

#[derive(Debug)]
struct WaiterWorkflow {
    received: Option<Vec<u8>>,
}

impl Workflow for WaiterWorkflow {
    type State = Option<Vec<u8>>;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            schema::EventKind::SignalReceived {
                name,
                payload_inline,
                payload_ref,
                ..
            } if name == APPROVE_SIGNAL => {
                if payload_ref.is_some() && payload_inline.is_none() {
                    return Err(WorkflowError::InvalidTransition(
                        "SignalReceived payload blob was not resolved".to_string(),
                    ));
                }
                let payload = payload_inline.clone().unwrap_or_default();
                self.received = Some(payload.clone());
                Ok(vec![Command::CompleteRun { result: payload }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.received).unwrap()
    }
}

#[derive(Debug)]
struct CancellableWorkflow {
    cancelled: bool,
}

impl Workflow for CancellableWorkflow {
    type State = bool;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            schema::EventKind::CancelRequested => {
                self.cancelled = true;
                Ok(vec![Command::FailRun {
                    error_class: ErrorClass::Cancelled,
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.cancelled).unwrap()
    }
}

/// 构造包含 conformance 固定工作流的目录。
pub fn catalog() -> Arc<dyn WorkflowCatalog> {
    let mut library = WorkflowLibrary::new();
    library.register(WORKFLOW_IMMEDIATE, || ImmediateWorkflow {
        completed: false,
    });
    library.register(WORKFLOW_WAITER, || WaiterWorkflow { received: None });
    library.register(WORKFLOW_CANCELLABLE, || CancellableWorkflow {
        cancelled: false,
    });
    library.into_catalog()
}

/// 运行全部 conformance v0 断言。
pub async fn run_suite<E: Execution>(backend: &E) {
    check_capabilities(backend).await;
    start_echo_and_query(backend).await;
    signal_completes_waiter(backend).await;
    stable_errors(backend).await;
    cancel_marks_cancelled(backend).await;
}

/// 校验能力声明可重复读取，且支持套件依赖的 signal 与 cancel。
pub async fn check_capabilities<E: Execution>(backend: &E) {
    let capabilities = backend.capabilities();
    assert_eq!(capabilities, backend.capabilities());
    assert!(capabilities.signals, "backend must declare signal support");
    assert!(capabilities.cancel, "backend must declare cancel support");
}

/// 校验 start 输入回显、query 终态摘要、last_seq 与 state_hash。
pub async fn start_echo_and_query<E: Execution>(backend: &E) {
    let inputs = [b"hello".to_vec(), vec![b'x'; 10 * 1024]];
    for input in inputs {
        let run_id = backend
            .start(StartRequest {
                workflow: WORKFLOW_IMMEDIATE.to_string(),
                input: input.clone(),
            })
            .await
            .unwrap();
        let view = wait_terminal(backend, run_id).await;
        assert_eq!(view.run_id, run_id);
        assert_eq!(view.workflow, WORKFLOW_IMMEDIATE);
        assert_eq!(
            view.status,
            RunStatus::Completed {
                result_digest: Digest::of_bytes(&input)
            }
        );
        assert_eq!(view.last_seq, 1);
        assert_eq!(view.state_hash, canonical_state_hash(&true).unwrap());
    }
}

/// 校验运行中 query 状态与 signal 载荷传递、完成后的状态摘要。
pub async fn signal_completes_waiter<E: Execution>(backend: &E) {
    let payloads = [b"go".to_vec(), vec![b'y'; 10 * 1024]];
    for payload in payloads {
        let run_id = backend
            .start(StartRequest {
                workflow: WORKFLOW_WAITER.to_string(),
                input: b"start".to_vec(),
            })
            .await
            .unwrap();
        let running = backend.query(run_id).await.unwrap();
        assert_eq!(running.status, RunStatus::Running);
        assert_eq!(running.last_seq, 0);
        assert_eq!(
            running.state_hash,
            canonical_state_hash(&Option::<Vec<u8>>::None).unwrap()
        );

        backend
            .signal(
                run_id,
                Signal {
                    name: APPROVE_SIGNAL.to_string(),
                    payload: payload.clone(),
                },
            )
            .await
            .unwrap();
        let done = wait_terminal(backend, run_id).await;
        assert_eq!(
            done.status,
            RunStatus::Completed {
                result_digest: Digest::of_bytes(&payload)
            }
        );
        assert_eq!(done.last_seq, 2);
        assert_eq!(
            done.state_hash,
            canonical_state_hash(&Some(payload)).unwrap()
        );
    }
}

/// 校验未知 run、未知工作流与已终止 run 的错误分类。
pub async fn stable_errors<E: Execution>(backend: &E) {
    let missing = schema::RunId::new();
    assert!(matches!(
        backend.query(missing).await,
        Err(ExecutionError::RunNotFound(id)) if id == missing
    ));
    assert!(matches!(
        backend
            .signal(
                missing,
                Signal {
                    name: APPROVE_SIGNAL.to_string(),
                    payload: vec![],
                },
            )
            .await,
        Err(ExecutionError::RunNotFound(id)) if id == missing
    ));
    assert!(matches!(
        backend.cancel(missing).await,
        Err(ExecutionError::RunNotFound(id)) if id == missing
    ));

    let unknown = "conformance.unknown-workflow".to_string();
    assert!(matches!(
        backend
            .start(StartRequest {
                workflow: unknown.clone(),
                input: vec![],
            })
            .await,
        Err(ExecutionError::UnknownWorkflow(name)) if name == unknown
    ));

    let run_id = backend
        .start(StartRequest {
            workflow: WORKFLOW_IMMEDIATE.to_string(),
            input: b"done".to_vec(),
        })
        .await
        .unwrap();
    let view = wait_terminal(backend, run_id).await;
    assert!(matches!(view.status, RunStatus::Completed { .. }));
    assert!(matches!(
        backend
            .signal(
                run_id,
                Signal {
                    name: APPROVE_SIGNAL.to_string(),
                    payload: vec![],
                },
            )
            .await,
        Err(ExecutionError::RunTerminal(id)) if id == run_id
    ));
}

/// 校验取消事件交给状态机处理、终态为 `Cancelled` 以及重复取消幂等。
pub async fn cancel_marks_cancelled<E: Execution>(backend: &E) {
    let run_id = backend
        .start(StartRequest {
            workflow: WORKFLOW_CANCELLABLE.to_string(),
            input: vec![],
        })
        .await
        .unwrap();
    let running = backend.query(run_id).await.unwrap();
    assert_eq!(running.status, RunStatus::Running);
    assert_eq!(running.last_seq, 0);
    assert_eq!(running.state_hash, canonical_state_hash(&false).unwrap());

    backend.cancel(run_id).await.unwrap();
    let cancelled = wait_terminal(backend, run_id).await;
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert_eq!(cancelled.last_seq, 2);
    assert_eq!(cancelled.state_hash, canonical_state_hash(&true).unwrap());

    backend.cancel(run_id).await.unwrap();
    assert!(matches!(
        backend
            .signal(
                run_id,
                Signal {
                    name: APPROVE_SIGNAL.to_string(),
                    payload: vec![],
                },
            )
            .await,
        Err(ExecutionError::RunTerminal(id)) if id == run_id
    ));
}

async fn wait_terminal<E: Execution>(backend: &E, run_id: schema::RunId) -> RunView {
    for _ in 0..500 {
        let view = backend.query(run_id).await.unwrap();
        if view.status != RunStatus::Running {
            return view;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("run {run_id} did not reach terminal state");
}
