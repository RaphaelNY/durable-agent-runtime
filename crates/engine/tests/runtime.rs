//! 单写者事件循环测试：验证“先持久化再派发命令”、重启重发未完成活动且不重复写调度事件、
//! 运行结束退出循环，以及非确定性分歧时保留原日志（CONTRACTS §4）。

mod common;

use std::sync::{Arc, Mutex};

use common::{BookHotel, run_a, scheduled, started};
use engine::journal::Journal;
use engine::replay::ReplayError;
use engine::runtime::{EngineCommand, RunError, RunInput, spawn_run_loop};
use schema::EventKind;
use tokio::sync::mpsc;

#[tokio::test]
async fn loop_persists_commands_and_processes_activity_results() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let mut journal = Journal::create(&path).unwrap();
    journal.append(&started(run_a())).unwrap();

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
    journal.append(&started(run_a())).unwrap();
    journal
        .append(&scheduled(run_a(), 1, 1, "llm.decide", b"decide"))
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
    journal.append(&started(run_a())).unwrap();
    journal
        .append(&scheduled(run_a(), 1, 1, "llm.decide", b"decide"))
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
