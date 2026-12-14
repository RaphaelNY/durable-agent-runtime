//! 单写者事件循环测试：验证“先持久化再派发命令”、重启重发未完成活动且不重复写调度事件、
//! 运行结束退出循环，以及非确定性分歧时保留原日志（CONTRACTS §4）。

use std::sync::{Arc, Mutex};

use engine::journal::Journal;
use engine::replay::ReplayError;
use engine::run_loop::{EngineCommand, RunError, RunInput, spawn_run_loop};
use schema::{
    Command, Digest, EventEnvelope, EventId, EventKind, IdempotencyKey, RunId, Workflow,
    WorkflowError, canonical_state_hash,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct HotelState {
    decision: Option<Vec<u8>>,
    booking: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
struct BookHotel {
    state: HotelState,
    drift: bool,
}

impl Workflow for BookHotel {
    type State = HotelState;

    fn on_event(&mut self, event: &EventEnvelope) -> Result<Vec<Command>, WorkflowError> {
        let params: &[u8] = if self.drift { b"decide-v2" } else { b"decide" };
        match &event.kind {
            EventKind::RunStarted { .. } => Ok(vec![Command::ScheduleActivity {
                step_id: 1,
                name: "llm.decide".to_string(),
                params: params.to_vec(),
                timeout_ms: 5_000,
                max_attempts: 3,
            }]),
            EventKind::ActivityCompleted {
                step_id: 1,
                result_inline: Some(bytes),
                ..
            } => {
                self.state.decision = Some(bytes.clone());
                Ok(vec![Command::ScheduleActivity {
                    step_id: 2,
                    name: "hotel.book".to_string(),
                    params: b"book".to_vec(),
                    timeout_ms: 5_000,
                    max_attempts: 3,
                }])
            }
            EventKind::ActivityCompleted {
                step_id: 2,
                result_inline: Some(bytes),
                ..
            } => {
                self.state.booking = Some(bytes.clone());
                Ok(vec![Command::CompleteRun {
                    result: bytes.clone(),
                }])
            }
            _ => Ok(vec![]),
        }
    }

    fn state_hash(&self) -> Digest {
        canonical_state_hash(&self.state).unwrap()
    }
}

fn run_id() -> RunId {
    RunId::from_ulid("01BX5ZZKBKACTAV9WEVGEMMVRZ").unwrap()
}

fn started() -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id: run_id(),
        seq: 0,
        ts_ms: 1_700_000_000_000,
        schema_version: 1,
        kind: EventKind::RunStarted {
            workflow: "book_hotel".to_string(),
            input_digest: Digest::of_bytes(b"input"),
        },
    }
}

fn scheduled(step_id: u64, name: &str, params: &[u8]) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::new(),
        run_id: run_id(),
        seq: 1,
        ts_ms: 1_700_000_000_001,
        schema_version: 1,
        kind: EventKind::ActivityScheduled {
            step_id,
            name: name.to_string(),
            params_digest: Digest::of_bytes(params),
            idempotency_key: IdempotencyKey::derive(run_id(), step_id).to_string(),
            timeout_ms: 5_000,
            max_attempts: 3,
        },
    }
}

#[tokio::test]
async fn loop_persists_commands_and_processes_activity_results() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&started()).unwrap();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (handle, task) = spawn_run_loop(
        journal,
        BookHotel::default(),
        || 1_700_000_000_000,
        move |cmd| {
            tx.send(cmd).unwrap();
        },
    )
    .await
    .unwrap();

    let first = rx.recv().await.unwrap();
    assert!(matches!(
        first,
        EngineCommand::ScheduleActivity { step_id: 1, .. }
    ));

    handle
        .send(RunInput::ActivityCompleted {
            step_id: 1,
            attempt: 1,
            result: b"hotel-42".to_vec(),
        })
        .await
        .unwrap();
    let second = rx.recv().await.unwrap();
    assert!(matches!(
        second,
        EngineCommand::ScheduleActivity { step_id: 2, .. }
    ));

    handle
        .send(RunInput::ActivityCompleted {
            step_id: 2,
            attempt: 1,
            result: b"booking-99".to_vec(),
        })
        .await
        .unwrap();
    let third = rx.recv().await.unwrap();
    assert_eq!(
        third,
        EngineCommand::CompleteRun {
            result: b"booking-99".to_vec()
        }
    );

    task.await.unwrap().unwrap();

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    let kinds: Vec<_> = events.iter().map(|e| &e.kind).collect();
    assert_eq!(kinds.len(), 6);
    assert!(matches!(kinds[0], EventKind::RunStarted { .. }));
    assert!(matches!(
        kinds[1],
        EventKind::ActivityScheduled { step_id: 1, .. }
    ));
    assert!(matches!(
        kinds[2],
        EventKind::ActivityCompleted { step_id: 1, .. }
    ));
    assert!(matches!(
        kinds[3],
        EventKind::ActivityScheduled { step_id: 2, .. }
    ));
    assert!(matches!(
        kinds[4],
        EventKind::ActivityCompleted { step_id: 2, .. }
    ));
    assert!(matches!(kinds[5], EventKind::RunCompleted { .. }));
}

#[tokio::test]
async fn restart_redispatches_pending_activity_without_duplicate_event() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&started()).unwrap();
    journal
        .append(&scheduled(1, "llm.decide", b"decide"))
        .unwrap();

    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = seen.clone();
    let (_handle, task) = spawn_run_loop(
        journal,
        BookHotel::default(),
        || 1_700_000_000_000,
        move |cmd| {
            sink_seen.lock().unwrap().push(cmd);
        },
    )
    .await
    .unwrap();

    // 没有新输入时，恢复后应立即重发已调度未完成的 step 1。
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let dispatched = seen.lock().unwrap();
    assert_eq!(dispatched.len(), 1);
    assert!(matches!(
        dispatched[0],
        EngineCommand::ScheduleActivity { step_id: 1, .. }
    ));
    drop(dispatched);

    let journal = Journal::open(&path).unwrap();
    assert_eq!(journal.read_events().unwrap().len(), 2);
    task.abort();
}

#[tokio::test]
async fn non_deterministic_replay_pauses_without_run_failed_event() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&started()).unwrap();
    journal
        .append(&scheduled(1, "llm.decide", b"decide"))
        .unwrap();

    let result = spawn_run_loop(
        journal,
        BookHotel {
            drift: true,
            ..BookHotel::default()
        },
        || 1_700_000_000_000,
        |_| {},
    )
    .await;

    assert!(matches!(
        result,
        Err(RunError::Replay(ReplayError::NonDeterministic {
            seq: 1,
            ..
        }))
    ));

    let journal = Journal::open(&path).unwrap();
    let events = journal.read_events().unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.kind, EventKind::RunFailed { .. }))
    );
}
