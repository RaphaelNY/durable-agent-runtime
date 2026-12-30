//! 信号与取消运行时测试：验证 `CancelRequested` 交由状态机决定后续命令，
//! 取消后到达的活动结果仍被记录并由状态机决定是否采纳（CONTRACTS §5）。

mod common;

use common::{run_a, started};
use engine::journal::Journal;
use engine::replay::replay;
use engine::runtime::{EngineCommand, RunInput, spawn_run_loop};
use schema::{Command, Digest, EventEnvelope, EventKind, Workflow, WorkflowError};
use tokio::sync::mpsc;

#[derive(Debug, Default)]
struct LateResultWorkflow {
    cancel_requested: bool,
    late_result: Option<Vec<u8>>,
}

impl Workflow for LateResultWorkflow {
    type State = (bool, Option<Vec<u8>>);

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::ScheduleActivity {
                step_id: 1,
                name: "slow".to_string(),
                params: b"{}".to_vec(),
                timeout_ms: 5_000,
                max_attempts: 1,
            }]),
            EventKind::CancelRequested => {
                self.cancel_requested = true;
                Ok(vec![])
            }
            EventKind::ActivityCompleted {
                step_id: 1,
                result_inline: Some(bytes),
                ..
            } => {
                self.late_result = Some(bytes.clone());
                Ok(vec![Command::CompleteRun {
                    result: bytes.clone(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        schema::canonical_state_hash(&(self.cancel_requested, self.late_result.clone())).unwrap()
    }
}

#[tokio::test]
async fn cancel_request_keeps_loop_alive_and_records_late_activity_result() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&started(run_a())).unwrap();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (handle, task) = spawn_run_loop(
        journal,
        LateResultWorkflow::default(),
        || 1_700_000_000_000,
        move |cmd| {
            tx.send(cmd).unwrap();
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        rx.recv().await.unwrap(),
        EngineCommand::ScheduleActivity { step_id: 1, .. }
    ));

    handle.send(RunInput::Cancel).await.unwrap();
    assert!(
        rx.try_recv().is_err(),
        "CancelRequested alone must not emit terminal command"
    );

    handle
        .send(RunInput::ActivityCompleted {
            step_id: 1,
            attempt: 1,
            result: b"late-result".to_vec(),
        })
        .await
        .unwrap();
    assert_eq!(
        rx.recv().await.unwrap(),
        EngineCommand::CompleteRun {
            result: b"late-result".to_vec()
        }
    );
    task.await.unwrap().unwrap();

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    let kinds: Vec<_> = events.iter().map(|e| &e.kind).collect();
    assert_eq!(kinds.len(), 5);
    assert!(matches!(kinds[0], EventKind::RunStarted { .. }));
    assert!(matches!(
        kinds[1],
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));
    assert!(matches!(kinds[2], EventKind::CancelRequested));
    assert!(matches!(
        kinds[3],
        EventKind::ActivityCompleted { step_id: 1, .. }
    ));
    assert!(matches!(kinds[4], EventKind::RunCompleted { .. }));

    let outcome = replay(LateResultWorkflow::default(), &events).unwrap();
    assert_eq!(outcome.last_seq, 4);
    assert!(outcome.pending_commands.is_empty());
    assert!(outcome.pending_activities.is_empty());
}
