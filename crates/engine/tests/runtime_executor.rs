//! 单写者循环与 Activity 执行器、BlobStore 集成测试：
//! 验证大结果“先落盘 blob 再写事件”、重放解析 blob 还原状态，以及 NonIdempotentWrite 恢复挂起。

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use common::{run_a, scheduled, started};
use engine::activity::{
    Activity, ActivityContext, ActivityError, ActivityExecutor, ActivityRegistry, Idempotency,
    RetryPolicy,
};
use engine::blob::BlobStore;
use engine::journal::Journal;
use engine::runtime::{EngineCommand, spawn_run_loop_with_executor};
use schema::{Command, Digest, EventEnvelope, EventKind, Workflow, WorkflowError};
use tokio::sync::mpsc;

fn fixed_clock() -> u64 {
    1_700_000_000_000
}

struct BigRead;

impl Activity for BigRead {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        Idempotency::ReadOnly
    }

    async fn execute(
        &self,
        _: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        Ok("q".repeat(16 * 1024))
    }
}

struct ShellRm {
    calls: Arc<AtomicU32>,
}

impl Activity for ShellRm {
    type Input = serde_json::Value;
    type Output = String;

    fn idempotency(&self) -> Idempotency {
        Idempotency::NonIdempotentWrite
    }

    async fn execute(
        &self,
        _: &ActivityContext,
        _: Self::Input,
    ) -> Result<Self::Output, ActivityError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok("deleted".to_string())
    }
}

#[derive(Debug, Default)]
struct BigResultWorkflow {
    received_len: usize,
}

impl Workflow for BigResultWorkflow {
    type State = usize;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::ScheduleActivity {
                step_id: 1,
                name: "big.read".to_string(),
                params: b"{}".to_vec(),
                timeout_ms: 500,
                max_attempts: 2,
            }]),
            EventKind::ActivityCompleted {
                step_id: 1,
                result_inline: Some(bytes),
                ..
            } => {
                self.received_len = bytes.len();
                Ok(vec![Command::CompleteRun {
                    result: b"ok".to_vec(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&self.received_len).unwrap()
    }
}

#[tokio::test]
async fn large_result_persists_blob_before_event_and_replays_with_resolved_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();

    let mut registry = ActivityRegistry::new();
    registry.register("big.read", BigRead);
    let blobs = BlobStore::new(dir.path().join("blobs")).unwrap();
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(registry),
        blobs.clone(),
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as fn() -> u64,
    ));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (_handle, task) = spawn_run_loop_with_executor(
        journal,
        BigResultWorkflow::default(),
        executor,
        fixed_clock as fn() -> u64,
        move |cmd| {
            tx.send(cmd).unwrap();
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        rx.recv().await.unwrap(),
        EngineCommand::ScheduleActivity { .. }
    ));
    assert!(matches!(
        rx.recv().await.unwrap(),
        EngineCommand::CompleteRun { .. }
    ));
    task.await.unwrap().unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let events = journal.read_events().unwrap();
    let completed_event = events
        .iter()
        .find(|e| matches!(e.kind, EventKind::ActivityCompleted { .. }))
        .unwrap();
    let (blob_ref, result_digest) = match &completed_event.kind {
        EventKind::ActivityCompleted {
            result_inline,
            result_ref,
            result_digest,
            ..
        } => {
            assert!(result_inline.is_none(), "16 KiB result must use blob");
            (result_ref.clone().unwrap(), *result_digest)
        }
        _ => unreachable!(),
    };
    assert_eq!(blob_ref.digest, result_digest);
    assert_eq!(blobs.get(&blob_ref).unwrap().len(), 16 * 1024 + 2);
}

#[derive(Debug)]
struct ShellWorkflow;

impl Workflow for ShellWorkflow {
    type State = ();
    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        if matches!(event.kind, EventKind::RunStarted { .. }) {
            Ok(vec![Command::ScheduleActivity {
                step_id: 1,
                name: "shell.rm".to_string(),
                params: b"{}".to_vec(),
                timeout_ms: 5_000,
                max_attempts: 3,
            }])
        } else {
            Ok(vec![])
        }
    }
    fn state_hash(&self) -> Digest {
        Digest::of_bytes(b"shell")
    }
}

#[tokio::test]
async fn recovered_non_idempotent_write_is_suspended_without_execution() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&journal_path).unwrap();
    journal.append(&started(run_a())).unwrap();
    journal
        .append(&scheduled(run_a(), 1, 1, "shell.rm", b"{}"))
        .unwrap();

    let calls = Arc::new(AtomicU32::new(0));
    let mut registry = ActivityRegistry::new();
    registry.register(
        "shell.rm",
        ShellRm {
            calls: calls.clone(),
        },
    );
    let blobs = BlobStore::new(dir.path().join("blobs")).unwrap();
    let executor = Arc::new(ActivityExecutor::new(
        Arc::new(registry),
        blobs,
        RetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 4,
        },
        fixed_clock as fn() -> u64,
    ));

    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = seen.clone();
    let (_handle, task) = spawn_run_loop_with_executor(
        journal,
        ShellWorkflow,
        executor,
        fixed_clock as fn() -> u64,
        move |cmd| {
            sink_seen.lock().unwrap().push(cmd);
        },
    )
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let dispatched = seen.lock().unwrap();
    assert_eq!(dispatched.len(), 1);
    assert!(matches!(
        dispatched[0],
        EngineCommand::ActivitySuspended { step_id: 1, .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(dispatched);

    let journal = Journal::open(&journal_path).unwrap();
    assert_eq!(journal.read_events().unwrap().len(), 2);
    task.abort();
}
